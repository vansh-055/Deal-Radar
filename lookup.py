"""Live lookup: search any game, fetch its prices/metadata on demand, store and score it.

The leaderboard is pre-collected by `ingest` (rate limits make ranking everything live
impossible). This module covers the other case: checking one specific game the user
searches for. It reuses ingest.py's fetchers and writers, and scores through the same
`buried_gem_scores` SQL view, so there is one pipeline and one formula.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone
from decimal import Decimal

import psycopg

import db
import ingest
from ingest import CHEAPSHARK, STEAM_STORE, STEAM_STORE_ID, DealGame, IngestConfig, RateLimitedClient, UpstreamError

FRESH_HOURS = 6           # reuse stored prices younger than this
FORCE_MIN_MINUTES = 15    # "refresh now" is ignored if data is younger than this
_APP_URL = re.compile(r"store\.steampowered\.com/app/(\d+)")


class GameNotFound(LookupError):
    """Not a Steam game, or not sold in the US store."""


def parse_app_id(q: str) -> int | None:
    """Accept a bare Steam app id or a store.steampowered.com/app/<id> URL."""
    q = q.strip()
    if q.isdigit():
        return int(q)
    m = _APP_URL.search(q)
    return int(m.group(1)) if m else None


def _like_pattern(q: str) -> str:
    escaped = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def _clients() -> tuple[RateLimitedClient, RateLimitedClient]:
    # One user-triggered lookup = a handful of requests: short spacing, fail fast.
    return (RateLimitedClient("cheapshark", min_interval=0.2, max_retries=1, backoff=1.5),
            RateLimitedClient("steam", min_interval=0.3, max_retries=1, backoff=1.5))


_NOT_A_GAME = re.compile(
    r"\b(soundtrack|ost|demo|playtest|dlc|season pass|song pack|art ?book|wallpapers?|expansion pass)\b", re.I)


def _steam_search(q: str) -> list[tuple[int, str]]:
    """Steam's own store search: relevance-ranked (popular games first). Drops obvious non-games."""
    _, steam = _clients()
    data = steam.get_json(f"{STEAM_STORE}/api/storesearch/", {"term": q, "l": "english", "cc": "US"})
    return [(int(i["id"]), i.get("name", "")) for i in (data or {}).get("items", [])
            if i.get("type") == "app" and not _NOT_A_GAME.search(i.get("name", ""))]


def _cheapshark_search(q: str) -> list[tuple[int, str]]:
    cs, _ = _clients()
    found = cs.get_json(f"{CHEAPSHARK}/games", {"title": q, "limit": 15})
    return [(int(g["steamAppID"]), g.get("external", "")) for g in found or []
            if g.get("steamAppID") and str(g["steamAppID"]).isdigit()]


def search(conn: psycopg.Connection, q: str, limit: int = 10) -> list[dict]:
    """Games matching q in Steam's relevance order, flagged tracked/untracked.

    Steam store search ranks well-known games first (CheapShark's title search does not),
    CheapShark is the fallback if Steam is unavailable, and tracked games matching the
    title that neither search returned are appended."""
    q = q.strip()[:100]
    app_id = parse_app_id(q)
    candidates: list[tuple[int, str]] = []
    if app_id:
        candidates = [(app_id, f"Steam app {app_id}")]
    else:
        for source in (_steam_search, _cheapshark_search):
            try:
                candidates = source(q)
            except UpstreamError:
                candidates = []
            if candidates:
                break

    ids = list(dict.fromkeys(c[0] for c in candidates))
    rows = db.query(conn, "search_games", {
        "pattern": _like_pattern(q), "prefix": _like_pattern(q)[1:], "app_ids": ids, "limit": limit * 2})
    tracked = {r["steam_app_id"]: r for r in rows}

    results, seen = [], set()
    for sid, title in candidates:
        if sid in seen:
            continue
        seen.add(sid)
        row = tracked.get(sid)
        results.append({**row, "tracked": True} if row else {"steam_app_id": sid, "title": title, "tracked": False})
    results += [{**r, "tracked": True} for r in rows if r["steam_app_id"] not in seen]
    return results[:limit]


def _fetch_and_store(conn: psycopg.Connection, app_id: int) -> None:
    cs, steam = _clients()
    cfg = IngestConfig()
    captured_at = datetime.now(timezone.utc).replace(microsecond=0)

    details = ingest.fetch_steam_details(steam, app_id, cfg)
    if details is None or details.get("type") not in ("game", None):
        raise GameNotFound(f"Steam app {app_id} is not a game in the US store")

    # CheapShark: its game id (for multi-store prices) + Steam's rating, in one call.
    try:
        steam_deals = cs.get_json(f"{CHEAPSHARK}/deals", {"steamAppID": app_id, "storeID": STEAM_STORE_ID})
    except UpstreamError:
        steam_deals = []
    first = (steam_deals or [{}])[0]
    game = DealGame(
        steam_app_id=app_id,
        title=details.get("name") or first.get("title") or f"App {app_id}",
        cheapshark_game_id=int(first["gameID"]) if first.get("gameID") else None,
    )
    if first.get("steamRatingCount") and int(first["steamRatingCount"]) > 0:
        game.rating_count = int(first["steamRatingCount"])
        game.rating_pct = int(first.get("steamRatingPercent") or 0)
        game.rating_text = first.get("steamRatingText")
    if first.get("dealRating"):
        game.deal_ratings[STEAM_STORE_ID] = ingest.to_decimal(first["dealRating"])

    ingest.upsert_games(conn, {app_id: game})
    ingest.save_metadata(conn, app_id, details)

    price_rows, lows = ingest.fetch_store_prices(cs, {app_id: game}, cfg) if game.cheapshark_game_id else ([], [])
    # Steam's own price is authoritative and live; prefer it over CheapShark's copy.
    overview = details.get("price_overview")
    if overview and not details.get("is_free"):
        price_rows = [r for r in price_rows if r[1] != STEAM_STORE_ID]
        price_rows.append((app_id, STEAM_STORE_ID,
                           (Decimal(overview["final"]) / 100).quantize(Decimal("0.01")),
                           (Decimal(overview["initial"]) / 100).quantize(Decimal("0.01")),
                           game.deal_ratings.get(STEAM_STORE_ID)))
    ingest.save_prices(conn, price_rows, lows, captured_at)

    review, source = None, "steam"
    try:
        review = ingest.fetch_steam_reviews(steam, app_id)
    except UpstreamError:
        pass
    if review is None and game.rating_count:
        pos = round(game.rating_count * (game.rating_pct or 0) / 100)
        review, source = (pos, game.rating_count - pos, game.rating_text), "cheapshark"
    if review is not None:
        ingest.save_review(conn, app_id, *review, source, captured_at)


def lookup(conn: psycopg.Connection, app_id: int, force: bool = False) -> dict:
    """Return the scored row for app_id, fetching live data first if ours is stale."""
    age = conn.execute(
        "SELECT EXTRACT(EPOCH FROM now() - max(captured_at)) / 60 AS minutes "
        "FROM price_snapshots WHERE steam_app_id = %s", (app_id,)).fetchone()["minutes"]
    stale = age is None or age > FRESH_HOURS * 60 or (force and age > FORCE_MIN_MINUTES)
    if stale:
        _fetch_and_store(conn, app_id)
    rows = db.query(conn, "gem_by_id", {"steam_app_id": app_id})
    exists = rows or conn.execute("SELECT 1 FROM games WHERE steam_app_id = %s", (app_id,)).fetchone()
    if not exists:
        raise GameNotFound(f"Steam app {app_id} not found")
    return {"gem": rows[0] if rows else None, "refreshed": stale}
