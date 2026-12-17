"""ETL: CheapShark deals -> multi-store prices -> Steam enrichment -> PostgreSQL.

Pipeline (one run):
  1. Discover discounted games from CheapShark (Steam / GOG / Epic deal lists).
  2. Snapshot current prices for every tracked store + CheapShark's all-time low
     (batched /games?ids= calls, 25 games per request).
  3. Enrich games from the Steam Storefront API (metadata, cached 7 days) and the
     Steam Reviews API (review counts), ~1.5 s between Steam requests.
  4. Snapshot Steam's featured/promoted lists (used to rank featured games lower).
  5. Optionally (--with-xbox) match games on the Microsoft Store and snapshot prices.

All writes are parameterized and grouped into transactions.
"""
from __future__ import annotations

import logging
import random
import re
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation

import psycopg
import requests

log = logging.getLogger("ingest")

USER_AGENT = "BuriedGemEngine/1.0 (open-source game deal discovery tool)"
CHEAPSHARK = "https://www.cheapshark.com/api/1.0"
STEAM_STORE = "https://store.steampowered.com"
MS_CATALOG = "https://displaycatalog.mp.microsoft.com/v7.0"

STORE_IDS = {"steam": 1, "gog": 7, "epic": 25}
XBOX_STORE_ID = 1001
STEAM_STORE_ID = 1


class UpstreamError(RuntimeError):
    """A request failed permanently (bad status, retries exhausted, non-JSON)."""


# --------------------------------------------------------------------------- HTTP
class RateLimitedClient:
    """requests.Session wrapper: minimum spacing between calls + retry with backoff."""

    RETRY_STATUSES = {403, 429, 500, 502, 503, 504}  # Steam answers 403 when throttling

    def __init__(self, name: str, min_interval: float, max_retries: int = 4, backoff: float = 2.0):
        self.name = name
        self.min_interval = min_interval
        self.max_retries = max_retries
        self.backoff = backoff
        self._last_call = 0.0
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})

    def _throttle(self) -> None:
        wait = self.min_interval - (time.monotonic() - self._last_call)
        if wait > 0:
            time.sleep(wait)
        self._last_call = time.monotonic()

    def get(self, url: str, params: dict | None = None) -> requests.Response:
        for attempt in range(self.max_retries + 1):
            self._throttle()
            retry_after = None
            try:
                resp = self.session.get(url, params=params, timeout=20, allow_redirects=False)
            except requests.RequestException as exc:
                reason = f"{type(exc).__name__}: {exc}"
            else:
                if resp.status_code == 200:
                    return resp
                if resp.status_code not in self.RETRY_STATUSES:
                    raise UpstreamError(f"{self.name}: HTTP {resp.status_code} for {resp.url}")
                reason = f"HTTP {resp.status_code}"
                retry_after = resp.headers.get("Retry-After")
            if attempt == self.max_retries:
                break
            delay = self.backoff ** (attempt + 1) + random.uniform(0, 0.5)
            if retry_after and retry_after.isdigit():
                delay = max(delay, float(retry_after))
            log.warning("%s: %s, retrying in %.1fs (attempt %d/%d)",
                        self.name, reason, delay, attempt + 1, self.max_retries)
            time.sleep(delay)
        raise UpstreamError(f"{self.name}: gave up after {self.max_retries} retries ({url})")

    def get_json(self, url: str, params: dict | None = None):
        resp = self.get(url, params)
        try:
            return resp.json()
        except ValueError as exc:
            raise UpstreamError(f"{self.name}: non-JSON response from {resp.url}") from exc


# --------------------------------------------------------------------------- parsing helpers
def to_decimal(value) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        return Decimal(str(value)).quantize(Decimal("0.01"))
    except InvalidOperation:
        return None


def parse_steam_date(text: str | None) -> date | None:
    if not text:
        return None
    for fmt in ("%b %d, %Y", "%d %b, %Y", "%B %d, %Y", "%d %B, %Y", "%b %Y", "%Y"):
        try:
            return datetime.strptime(text.strip(), fmt).date()
        except ValueError:
            continue
    return None


def normalize_title(title: str) -> str:
    t = title.lower().replace("&", " and ")
    t = re.sub(r"[™®©]", "", t)
    t = re.sub(r"[^a-z0-9]+", " ", t)
    return re.sub(r"\s+", " ", t).strip()


_EDITION_WORDS = re.compile(
    r"\b(edition|remastered|definitive|complete|goty|game of the year|deluxe|ultimate|"
    r"enhanced|directors cut|director s cut|anniversary|windows|pc|xbox series x s|xbox one)\b"
)


def match_store_title(title: str, candidates: list[tuple[str, str]]) -> tuple[str, str] | None:
    """Pick a confident (product_id, title) match, or None. Exact normalized title wins;
    otherwise accept '<title> <edition words>' (e.g. 'Hollow Knight: Voidheart Edition')."""
    want = normalize_title(title)
    for pid, cand in candidates:
        if normalize_title(cand) == want:
            return pid, cand
    for pid, cand in candidates:
        norm = normalize_title(cand)
        if norm.startswith(want + " "):
            remainder = norm[len(want):].strip()
            if _EDITION_WORDS.search(remainder) and len(remainder.split()) <= 5:
                return pid, cand
    return None


# --------------------------------------------------------------------------- data model
@dataclass
class DealGame:
    steam_app_id: int
    title: str
    cheapshark_game_id: int | None
    rating_pct: int | None = None
    rating_count: int | None = None
    rating_text: str | None = None
    deal_ratings: dict[int, Decimal] = field(default_factory=dict)  # store_id -> rating
    listed_prices: dict[int, tuple[Decimal, Decimal]] = field(default_factory=dict)


@dataclass
class IngestConfig:
    store_ids: list[int] = field(default_factory=lambda: [1, 7, 25])
    upper_price: float = 60
    page_size: int = 60
    max_pages: int = 20                 # per store
    enrich_limit: int | None = None     # max games to hit Steam for, per run
    metadata_stale_days: int = 7
    review_ttl_hours: int = 24
    with_xbox: bool = False
    steam_delay: float = 1.5
    cheapshark_delay: float = 1.0
    market: str = "us"


# --------------------------------------------------------------------------- extract
def fetch_deals(cs: RateLimitedClient, cfg: IngestConfig) -> dict[int, DealGame]:
    """Paginate each store's CheapShark deal list; keep games that have a Steam app id.

    Stores are read separately so a big one can't crowd the others out of the page budget."""
    games: dict[int, DealGame] = {}
    for store_id in cfg.store_ids:
        _fetch_store_deals(cs, cfg, store_id, games)
    return games


def _fetch_store_deals(cs: RateLimitedClient, cfg: IngestConfig, store_id: int,
                       games: dict[int, DealGame]) -> None:
    """Merge one store's deals into `games`."""
    total_pages = None
    for page in range(cfg.max_pages):
        params = {
            "storeID": store_id,
            "upperPrice": cfg.upper_price,
            "pageSize": cfg.page_size,
            "pageNumber": page,
            "onSale": 1,
        }
        resp = cs.get(f"{CHEAPSHARK}/deals", params)
        deals = resp.json()
        if total_pages is None:
            total_pages = int(resp.headers.get("X-Total-Page-Count", cfg.max_pages))
            log.info("store %d: %d pages of deals; fetching up to %d", store_id, total_pages, cfg.max_pages)
        if not deals:
            break
        for d in deals:
            app_id = d.get("steamAppID")
            if not app_id or not str(app_id).isdigit():
                continue  # no Steam identity -> cannot enrich, skip
            app_id = int(app_id)
            g = games.get(app_id)
            if g is None:
                g = games[app_id] = DealGame(
                    steam_app_id=app_id,
                    title=d.get("title") or f"App {app_id}",
                    cheapshark_game_id=int(d["gameID"]) if d.get("gameID") else None,
                )
            if d.get("steamRatingCount") and int(d["steamRatingCount"]) > 0:
                g.rating_count = int(d["steamRatingCount"])
                g.rating_pct = int(d.get("steamRatingPercent") or 0)
                g.rating_text = d.get("steamRatingText")
            if (rating := to_decimal(d.get("dealRating"))) is not None:
                g.deal_ratings[store_id] = rating
            sale, normal = to_decimal(d.get("salePrice")), to_decimal(d.get("normalPrice"))
            if sale is not None and normal is not None:
                g.listed_prices[store_id] = (sale, normal)
        log.info("store %d page %d: %d deals, %d unique Steam games so far", store_id, page, len(deals), len(games))
        if page + 1 >= total_pages:
            break


def fetch_store_prices(cs: RateLimitedClient, games: dict[int, DealGame], cfg: IngestConfig):
    """Batch /games?ids= (25 per call) -> current price per tracked store + all-time low.

    Returns (price_rows, lows) where price_rows = [(app_id, store_id, sale, normal, rating)]."""
    by_cs_id = {g.cheapshark_game_id: g for g in games.values() if g.cheapshark_game_id}
    ids = list(by_cs_id)
    price_rows, lows = [], []
    seen: set[tuple[int, int]] = set()
    for i in range(0, len(ids), 25):
        chunk = ids[i:i + 25]
        try:
            data = cs.get_json(f"{CHEAPSHARK}/games", {"ids": ",".join(map(str, chunk))})
        except UpstreamError as exc:
            log.warning("multi-store lookup failed for %d games: %s", len(chunk), exc)
            continue
        for cs_id, entry in (data or {}).items():
            g = by_cs_id.get(int(cs_id))
            if g is None or not isinstance(entry, dict):
                continue
            for deal in entry.get("deals", []):
                store_id = int(deal["storeID"])
                if store_id not in cfg.store_ids or (g.steam_app_id, store_id) in seen:
                    continue
                sale, normal = to_decimal(deal.get("price")), to_decimal(deal.get("retailPrice"))
                if sale is None or normal is None:
                    continue
                seen.add((g.steam_app_id, store_id))
                price_rows.append((g.steam_app_id, store_id, sale, normal, g.deal_ratings.get(store_id)))
            low = entry.get("cheapestPriceEver") or {}
            if (low_price := to_decimal(low.get("price"))) is not None:
                achieved = datetime.fromtimestamp(int(low["date"]), tz=timezone.utc) if low.get("date") else None
                lows.append((g.steam_app_id, low_price, achieved))
        log.info("multi-store prices: %d/%d games looked up", min(i + 25, len(ids)), len(ids))

    # Fall back to prices from the deal list for anything the batch lookup missed.
    for g in games.values():
        for store_id, (sale, normal) in g.listed_prices.items():
            if (g.steam_app_id, store_id) not in seen:
                seen.add((g.steam_app_id, store_id))
                price_rows.append((g.steam_app_id, store_id, sale, normal, g.deal_ratings.get(store_id)))
    return price_rows, lows


def fetch_steam_details(steam: RateLimitedClient, app_id: int, cfg: IngestConfig) -> dict | None:
    data = steam.get_json(f"{STEAM_STORE}/api/appdetails",
                          {"appids": app_id, "cc": cfg.market, "l": "english"})
    entry = (data or {}).get(str(app_id)) or {}
    return entry.get("data") if entry.get("success") else None


def fetch_steam_reviews(steam: RateLimitedClient, app_id: int) -> tuple[int, int, str | None] | None:
    data = steam.get_json(f"{STEAM_STORE}/appreviews/{app_id}",
                          {"json": 1, "language": "all", "purchase_type": "all", "num_per_page": 0})
    if not data or data.get("success") != 1:
        return None
    q = data.get("query_summary") or {}
    return int(q.get("total_positive", 0)), int(q.get("total_negative", 0)), q.get("review_score_desc")


def fetch_featured(steam: RateLimitedClient, cfg: IngestConfig) -> list[tuple[int, str]]:
    """(app_id, category) pairs for everything Steam is currently promoting."""
    pairs: set[tuple[int, str]] = set()
    try:
        cats = steam.get_json(f"{STEAM_STORE}/api/featuredcategories", {"cc": cfg.market, "l": "english"})
        for key, block in (cats or {}).items():
            if not isinstance(block, dict) or key == "coming_soon":
                continue
            category = block.get("id") or key
            for item in block.get("items", []):
                if item.get("id") and item.get("type", 0) == 0:
                    pairs.add((int(item["id"]), category))
        front = steam.get_json(f"{STEAM_STORE}/api/featured", {"cc": cfg.market, "l": "english"})
        for key in ("large_capsules", "featured_win"):
            for item in (front or {}).get(key, []):
                if item.get("id") and item.get("type", 0) == 0:
                    pairs.add((int(item["id"]), f"front_{key}"))
    except UpstreamError as exc:
        log.warning("featured lists unavailable: %s", exc)
    return sorted(pairs)


def search_xbox(ms: RateLimitedClient, title: str, market: str) -> list[tuple[str, str]]:
    data = ms.get_json(f"{MS_CATALOG}/productFamilies/autosuggest",
                       {"market": market.upper(), "languages": "en-us", "query": title,
                        "productFamilyNames": "Games"})
    out = []
    for family in (data or {}).get("Results", []):
        for p in family.get("Products", []):
            if p.get("Type") == "Game" and p.get("ProductId"):
                out.append((p["ProductId"], p.get("Title", "")))
    return out


def fetch_xbox_prices(ms: RateLimitedClient, product_ids: list[str], market: str) -> dict[str, tuple[Decimal, Decimal]]:
    """product_id -> (sale_price, normal_price) from purchasable SKUs."""
    prices = {}
    for i in range(0, len(product_ids), 20):
        chunk = product_ids[i:i + 20]
        data = ms.get_json(f"{MS_CATALOG}/products",
                           {"bigIds": ",".join(chunk), "market": market.upper(), "languages": "en-us"})
        for product in (data or {}).get("Products", []):
            sales, normals = [], []
            for sku in product.get("DisplaySkuAvailabilities", []):
                for avail in sku.get("Availabilities", []):
                    price = (avail.get("OrderManagementData") or {}).get("Price") or {}
                    if "Purchase" in avail.get("Actions", []) and price.get("ListPrice", 0) > 0:
                        sales.append(Decimal(str(price["ListPrice"])))
                        normals.append(Decimal(str(price.get("MSRP") or price["ListPrice"])))
            if sales:
                prices[product["ProductId"]] = (min(sales).quantize(Decimal("0.01")),
                                                max(normals).quantize(Decimal("0.01")))
    return prices


# --------------------------------------------------------------------------- load
def upsert_games(conn: psycopg.Connection, games: dict[int, DealGame]) -> None:
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO games (steam_app_id, title, cheapshark_game_id)
            VALUES (%s, %s, %s)
            ON CONFLICT (steam_app_id) DO UPDATE
               SET cheapshark_game_id = COALESCE(EXCLUDED.cheapshark_game_id, games.cheapshark_game_id)
            """,
            [(g.steam_app_id, g.title, g.cheapshark_game_id) for g in games.values()],
        )


def save_prices(conn, price_rows, lows, captured_at: datetime) -> None:
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO price_snapshots (steam_app_id, store_id, sale_price, normal_price, deal_rating, captured_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (steam_app_id, store_id, captured_at) DO NOTHING
            """,
            [(*row, captured_at) for row in price_rows],
        )
        cur.executemany(
            """
            INSERT INTO historical_lows (steam_app_id, lowest_price, achieved_at, captured_at)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (steam_app_id) DO UPDATE
               SET lowest_price = EXCLUDED.lowest_price,
                   achieved_at  = EXCLUDED.achieved_at,
                   captured_at  = EXCLUDED.captured_at
            """,
            [(*low, captured_at) for low in lows],
        )


def stale_metadata_ids(conn, app_ids: list[int], stale_days: int) -> set[int]:
    rows = conn.execute(
        """
        SELECT steam_app_id FROM games
        WHERE steam_app_id = ANY(%s)
          AND (metadata_updated_at IS NULL OR metadata_updated_at < now() - make_interval(days => %s))
        """,
        (app_ids, stale_days),
    ).fetchall()
    return {r["steam_app_id"] for r in rows}


def stale_review_ids(conn, app_ids: list[int], ttl_hours: int) -> set[int]:
    rows = conn.execute(
        """
        SELECT g.steam_app_id
        FROM games g
        LEFT JOIN LATERAL (
            SELECT captured_at FROM review_snapshots r
            WHERE r.steam_app_id = g.steam_app_id
            ORDER BY captured_at DESC LIMIT 1
        ) last ON TRUE
        WHERE g.steam_app_id = ANY(%s)
          AND (last.captured_at IS NULL OR last.captured_at < now() - make_interval(hours => %s))
        """,
        (app_ids, ttl_hours),
    ).fetchall()
    return {r["steam_app_id"] for r in rows}


def save_metadata(conn, app_id: int, details: dict | None) -> None:
    """Upsert Steam metadata + genres in one transaction. details=None marks 'checked, unavailable'."""
    with conn.transaction():
        if details is None:
            conn.execute("UPDATE games SET metadata_updated_at = now() WHERE steam_app_id = %s", (app_id,))
            return
        devs, pubs = details.get("developers") or [], details.get("publishers") or []
        conn.execute(
            """
            UPDATE games
               SET title = COALESCE(%s, title),
                   release_date = %s,
                   developer = %s,
                   publisher = %s,
                   is_free = %s,
                   metadata_updated_at = now()
             WHERE steam_app_id = %s
            """,
            (
                details.get("name"),
                parse_steam_date((details.get("release_date") or {}).get("date")),
                devs[0] if devs else None,
                pubs[0] if pubs else None,
                bool(details.get("is_free")),
                app_id,
            ),
        )
        conn.execute("DELETE FROM game_genres WHERE steam_app_id = %s", (app_id,))
        for genre in details.get("genres") or []:
            name = (genre.get("description") or "").strip()
            if not name:
                continue
            conn.execute(
                """
                WITH g AS (
                    INSERT INTO genres (name) VALUES (%(name)s)
                    ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
                    RETURNING genre_id
                )
                INSERT INTO game_genres (steam_app_id, genre_id)
                SELECT %(app)s, genre_id FROM g
                ON CONFLICT DO NOTHING
                """,
                {"name": name, "app": app_id},
            )


def save_review(conn, app_id: int, pos: int, neg: int, desc: str | None, source: str, captured_at) -> None:
    with conn.transaction():
        conn.execute(
            """
            INSERT INTO review_snapshots
                (steam_app_id, positive_reviews, negative_reviews, review_score_desc, source, captured_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (app_id, pos, neg, desc, source, captured_at),
        )


def save_featured(conn, pairs: list[tuple[int, str]], captured_at) -> int:
    """Only games already in `games` are recorded (FK); returns rows inserted."""
    if not pairs:
        return 0
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO featured_snapshots (steam_app_id, category, captured_at)
            SELECT f.app_id, f.category, %s
            FROM unnest(%s::int[], %s::text[]) AS f(app_id, category)
            JOIN games g ON g.steam_app_id = f.app_id
            ON CONFLICT DO NOTHING
            """,
            (captured_at, [p[0] for p in pairs], [p[1] for p in pairs]),
        )
        return cur.rowcount


# --------------------------------------------------------------------------- orchestration
def enrich_from_steam(conn, steam: RateLimitedClient, games: dict[int, DealGame],
                      cfg: IngestConfig, captured_at: datetime) -> None:
    app_ids = list(games)
    need_meta = stale_metadata_ids(conn, app_ids, cfg.metadata_stale_days)
    need_reviews = stale_review_ids(conn, app_ids, cfg.review_ttl_hours)
    todo = [a for a in app_ids if a in need_meta or a in need_reviews]
    fresh = len(app_ids) - len(todo)
    deferred = 0
    if cfg.enrich_limit is not None and len(todo) > cfg.enrich_limit:
        deferred = len(todo) - cfg.enrich_limit
        todo = todo[:cfg.enrich_limit]
    log.info("Steam enrichment: %d to process, %d already fresh, %d deferred by --limit; ~%.0f min",
             len(todo), fresh, deferred, len(todo) * 2 * cfg.steam_delay / 60)

    reviews_api_ok = True
    consecutive_review_failures = 0
    for n, app_id in enumerate(todo, 1):
        g = games[app_id]
        if app_id in need_meta:
            try:
                save_metadata(conn, app_id, fetch_steam_details(steam, app_id, cfg))
            except UpstreamError as exc:
                log.warning("appdetails %s failed: %s", app_id, exc)

        if app_id in need_reviews:
            result, source = None, "steam"
            if reviews_api_ok:
                try:
                    result = fetch_steam_reviews(steam, app_id)
                    consecutive_review_failures = 0
                except UpstreamError as exc:
                    consecutive_review_failures += 1
                    log.debug("reviews %s failed: %s", app_id, exc)
                    if consecutive_review_failures >= 3:
                        reviews_api_ok = False  # circuit breaker: stop burning 1.5s/request
                        log.warning("Steam reviews API failing repeatedly (%s); "
                                    "using CheapShark's mirrored Steam ratings for the rest of this run", exc)
            if result is None and g.rating_count:
                pos = round(g.rating_count * (g.rating_pct or 0) / 100)
                result, source = (pos, g.rating_count - pos, g.rating_text), "cheapshark"
            if result is not None:
                save_review(conn, app_id, *result, source, captured_at)

        if n % 10 == 0 or n == len(todo):
            log.info("  enriched %d/%d", n, len(todo))


def ingest_xbox(conn, games: dict[int, DealGame], cfg: IngestConfig, captured_at: datetime) -> None:
    ms = RateLimitedClient("microsoft", min_interval=0.5)
    rows = conn.execute(
        """
        SELECT g.steam_app_id, g.title, sl.external_id, sl.checked_at
        FROM games g
        LEFT JOIN store_listings sl ON sl.steam_app_id = g.steam_app_id AND sl.store_id = %s
        WHERE g.steam_app_id = ANY(%s)
        """,
        (XBOX_STORE_ID, list(games)),
    ).fetchall()
    now = datetime.now(timezone.utc)
    to_search = [r for r in rows if r["checked_at"] is None
                 or (r["external_id"] is None and (now - r["checked_at"]).days >= cfg.metadata_stale_days)]
    if cfg.enrich_limit is not None:
        to_search = to_search[:cfg.enrich_limit]
    log.info("Xbox: searching %d titles", len(to_search))

    listings = {r["steam_app_id"]: r["external_id"] for r in rows if r["external_id"]}
    for r in to_search:
        try:
            match = match_store_title(r["title"], search_xbox(ms, r["title"], cfg.market))
        except UpstreamError as exc:
            log.warning("Xbox search failed for %r: %s", r["title"], exc)
            continue
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO store_listings (steam_app_id, store_id, external_id, matched_title, checked_at)
                VALUES (%s, %s, %s, %s, now())
                ON CONFLICT (steam_app_id, store_id) DO UPDATE
                   SET external_id = EXCLUDED.external_id,
                       matched_title = EXCLUDED.matched_title,
                       checked_at = now()
                """,
                (r["steam_app_id"], XBOX_STORE_ID, match[0] if match else None, match[1] if match else None),
            )
        if match:
            listings[r["steam_app_id"]] = match[0]

    if not listings:
        log.info("Xbox: no matched listings")
        return
    try:
        prices = fetch_xbox_prices(ms, list(set(listings.values())), cfg.market)
    except UpstreamError as exc:
        log.warning("Xbox price lookup failed: %s", exc)
        return
    rows = [(app, XBOX_STORE_ID, *prices[pid], None) for app, pid in listings.items() if pid in prices]
    save_prices(conn, rows, [], captured_at)
    log.info("Xbox: %d matched listings, %d prices saved", len(listings), len(rows))


def run(conn: psycopg.Connection, cfg: IngestConfig) -> dict:
    captured_at = datetime.now(timezone.utc).replace(microsecond=0)  # one timestamp per run
    cs = RateLimitedClient("cheapshark", min_interval=cfg.cheapshark_delay)
    steam = RateLimitedClient("steam", min_interval=cfg.steam_delay)

    log.info("1/5 discovering deals (stores %s, <= $%s)", cfg.store_ids, cfg.upper_price)
    games = fetch_deals(cs, cfg)
    if not games:
        log.warning("no deals found; nothing to ingest")
        return {"games": 0}
    upsert_games(conn, games)

    log.info("2/5 snapshotting multi-store prices for %d games", len(games))
    price_rows, lows = fetch_store_prices(cs, games, cfg)
    save_prices(conn, price_rows, lows, captured_at)
    log.info("saved %d price snapshots, %d historical lows", len(price_rows), len(lows))

    log.info("3/5 enriching from Steam")
    enrich_from_steam(conn, steam, games, cfg, captured_at)

    log.info("4/5 snapshotting Steam featured lists")
    featured = save_featured(conn, fetch_featured(steam, cfg), captured_at)
    log.info("%d tracked games are currently featured by Steam", featured)

    if cfg.with_xbox:
        log.info("5/5 checking Xbox (Microsoft Store)")
        ingest_xbox(conn, games, cfg, captured_at)
    else:
        log.info("5/5 Xbox skipped (pass --with-xbox to enable)")

    return {"games": len(games), "price_snapshots": len(price_rows), "featured": featured}
