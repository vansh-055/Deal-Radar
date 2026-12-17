# Buried-Gem Deal Discovery Engine

During big Steam sales thousands of games are discounted at once, and the storefront spotlight goes to a handful of promoted titles. This engine finds the **popular, well-reviewed games on deep discount that Steam is *not* promoting**, and checks whether **GOG, Epic or Xbox** sells them for even less.

It is not a generic price tracker. It ranks deals with a composite `buried_gem_score` computed entirely in SQL (CTEs + window functions, no ORM).

**Stack:** Python 3.10+, PostgreSQL 14+ (3NF schema), CheapShark API, Steam Storefront/Reviews APIs, Microsoft Store catalog, FastAPI.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        CS[CheapShark API<br/>deals · multi-store prices · all-time low]
        SS[Steam Storefront API<br/>metadata · genres · featured lists]
        SR[Steam Reviews API<br/>review counts]
        MS[Microsoft Store catalog<br/>Xbox search + prices]
    end

    subgraph ETL["ingest.py (rate-limited, retry + backoff)"]
        D[1. Discover deals<br/>Steam / GOG / Epic]
        P[2. Snapshot prices<br/>25 games per call]
        E[3. Enrich from Steam<br/>1.5 s spacing, 7-day cache]
        F[4. Snapshot featured lists]
        X[5. Match + price on Xbox<br/>opt-in]
    end

    subgraph PG["PostgreSQL (3NF)"]
        T[(games · genres · game_genres<br/>stores · price_snapshots<br/>review_snapshots · featured_snapshots<br/>historical_lows · store_listings)]
        V[[VIEW buried_gem_scores<br/>CTEs + window functions]]
    end

    CS --> D --> P
    SS --> E
    SR --> E
    SS --> F
    MS --> X
    P & E & F & X --> T --> V
    V --> CLI[main.py CLI]
    V --> API[FastAPI api.py<br/>/gems · /gems/id/history]
```

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Local Postgres (or set DATABASE_URL to Neon / Supabase; see .env.example)
docker compose up -d        # or: docker run -d -p 5433:5432 -e POSTGRES_USER=gems \
                            #   -e POSTGRES_PASSWORD=gems -e POSTGRES_DB=gems postgres:16-alpine

python main.py init-db                          # tables, indexes, scoring view (idempotent)
python main.py ingest --with-xbox               # ~10 min first run, much faster afterwards
python main.py top-gems                         # overall leaderboard
python main.py top-gems --genre RPG --min-discount 80
python main.py history 239140                   # per-store price history for one game
uvicorn api:app --reload                        # UI: http://localhost:8000  ·  API docs: /docs
```

Useful `ingest` flags: `--max-pages N` (pages of 60 deals read per store, default 20), `--limit N` (cap Steam enrichment per run), `--stores steam,gog,epic`, `--with-xbox`.
Useful `top-gems` flags: `--min-discount` (75), `--min-positive` (70), `--min-reviews` (500), `--limit`, `--json`.

Run `ingest` on a schedule and history accumulates: historical lows and price percentiles get sharper with every run. The repo includes a GitHub Action that does this (see *Automatic refresh*).

**Live demo:** https://deal-radar-55.vercel.app

## The score

All four signals are normalized to [0, 1] inside the `buried_gem_scores` view ([queries.sql](queries.sql)); the weights are in one `params` CTE.

| Weight | Signal | Computation |
|---|---|---|
| 0.30 | **Discount depth** | `discount_pct / 100` of the cheapest current store |
| 0.25 | **Quality** | Wilson score lower bound (95%) of positive / total reviews, so 9/10 ranks below 950/1000 |
| 0.30 | **Popularity** | `ln(reviews / 100) / ln(1M / 100)`, clamped to 0..1 (zero at 100 reviews, full at 1M). More reviews means more proven; the log scale stops 1M-review games from dwarfing 50k |
| 0.15 | **Historical low** | Graded: `(historical_min / sale_price - 0.5) / 0.5`, clamped to 0..1 (full at the low, zero at 2× the low; within 5% counts as full), where `historical_min = LEAST(our MIN() OVER, CheapShark all-time low)` |
| ×0.6 | **Featured penalty** | If Steam promoted the game (front page, Specials, Top Sellers, Daily Deal…) in the last 14 days, it is **ranked lower, not removed** |

Example from a real run: ASTRONEER (90% off, 91% positive, 54k reviews) would score about 89 but scores **53.7** because it was in Steam's Specials row, so un-promoted deals outrank it.

Leaderboard queries also apply quality floors (`min_positive`, `min_reviews`), so a 55%-positive game can't ride a big discount to the top.

## Database design: why 3NF ([schema.sql](schema.sql))

| Table | Key | Holds |
|---|---|---|
| `games` | `steam_app_id` | facts about the game itself |
| `genres` / `game_genres` | `genre_id` / (`steam_app_id`, `genre_id`) | M:N genre membership |
| `stores` | `store_id` (= CheapShark storeID; Xbox = 1001) | storefronts |
| `price_snapshots` | `snapshot_id`, UNIQUE(app, store, captured_at) | price time series |
| `review_snapshots` | `review_id` | review-count time series |
| `featured_snapshots` | (app, category, captured_at) | what Steam was promoting, when |
| `historical_lows` | `steam_app_id` | CheapShark all-time cross-store low |
| `store_listings` | (app, store) | Xbox product-id mapping (NULL = no confident match, cached) |

- **1NF:** every column is atomic. Genres are a junction table, not a comma list. `developer`/`publisher` store the primary credit rather than a joined string.
- **2NF:** composite-key tables (`game_genres`, `featured_snapshots`, `store_listings`) have no attributes that depend on only part of the key.
- **3NF:** no non-key column depends on another non-key column.
  - Game metadata (title, developer) lives only in `games`, not repeated on each snapshot. Store names live only in `stores`.
  - `discount_pct` is fully determined by `sale_price` and `normal_price`. Storing it as a normal writable column would create a transitive dependency, so it is a **`GENERATED ALWAYS … STORED`** column. It can be indexed and queried, and can never drift from the prices.
  - Prices and reviews change over time, so they are separate snapshot tables keyed by time rather than mutable columns on `games`.
- **Indexes:** `(steam_app_id, captured_at DESC)` on both snapshot tables serves the `ROW_NUMBER() … ORDER BY captured_at DESC` dedupe; `(steam_app_id, store_id, captured_at DESC)` serves per-store latest-price lookups; `game_genres(genre_id, steam_app_id)` serves genre filters.

## SQL techniques used ([queries.sql](queries.sql))

- `ROW_NUMBER() OVER (PARTITION BY steam_app_id, store_id ORDER BY captured_at DESC)`: latest price per game per store; the same pattern dedupes reviews.
- A second `ROW_NUMBER()` over current offers picks the **cheapest store** per game.
- `MIN(sale_price) OVER (PARTITION BY steam_app_id)`: observed historical low.
- `PERCENT_RANK() OVER (PARTITION BY steam_app_id ORDER BY sale_price)`: where today's price sits in the game's price history (0 = cheapest seen).
- `DENSE_RANK() OVER (PARTITION BY genre_id ORDER BY buried_gem_score DESC)`: top 25 per genre, with ties sharing a rank.
- `MIN() OVER (… ROWS UNBOUNDED PRECEDING)` and `LAG()`: running low and price change in the history query.
- Wilson lower bound written out in plain SQL.

## Sample output (real run, Dec 2026: 234 games, 808 price snapshots, 147 Xbox matches)

`SELECT … FROM buried_gem_scores ORDER BY buried_gem_score DESC LIMIT 8;`

```
          title           |    best_store    | sale_price | steam_price |  off  | pos  | reviews | wilson | at_low | feat | score
--------------------------+------------------+------------+-------------+-------+------+---------+--------+--------+------+-------
 Dying Light              | Steam            |       2.49 |        2.49 | 90.04 | 94.0 |  100666 | 0.9385 | t      | f    | 91.35
 Before Your Eyes         | Steam            |       0.99 |        0.99 | 90.09 | 98.0 |   16043 | 0.9777 | t      | f    | 89.88
 Crypt of the NecroDancer | Steam            |       1.49 |        1.49 | 90.06 | 95.0 |   12617 | 0.9460 | t      | f    | 88.57
 Dead Space               | Epic Games Store |       5.99 |       59.99 | 90.02 | 89.0 |   33463 | 0.8866 | t      | f    | 88.19
 Dome Keeper              | GOG              |       1.79 |       17.99 | 90.05 | 93.0 |   12070 | 0.9253 | t      | f    | 87.88
 FAR: Lone Sails          | GOG              |       1.49 |       14.99 | 90.06 | 94.0 |    9066 | 0.9349 | t      | f    | 87.76
 A Way Out                | Epic Games Store |       2.99 |       29.99 | 90.03 | 88.0 |   26551 | 0.8760 | t      | f    | 87.54
 REMNANT II®              | Steam            |       4.99 |        4.99 | 90.02 | 85.0 |   27653 | 0.8457 | t      | f    | 86.69
```

Dead Space is $59.99 on Steam but $5.99 on Epic. That's the multi-store comparison at work.

Top gems per genre (`top_gems_by_genre`, ranks ≤ 2 shown):

```
  genre   | genre_rank |          title           | buried_gem_score
----------+------------+--------------------------+------------------
 Indie    |          1 | Before Your Eyes         |            89.88
 Indie    |          2 | Crypt of the NecroDancer |            88.57
 RPG      |          1 | Dying Light              |            91.35
 RPG      |          2 | Crypt of the NecroDancer |            88.57
 Strategy |          1 | Metal Fatigue            |            82.89
 Strategy |          2 | RAILGRADE                |            81.43
```

## Frontend

`static/index.html` is served at `/`. It is one page with no build step or dependencies; the chart is plain SVG.

- **Leaderboard:** filter by genre, minimum discount, minimum % positive, minimum review count, plus title search. Each row shows the best price, which store has it, and the Steam price when another store is cheaper. Featured games carry a "Featured" tag.
- **Game detail:** best price, all-time low, review score, buried-gem score, and the current price at every store.
- **Price-over-time chart:** one step line per store, colored by store (Steam, GOG, Epic, Xbox), and a dashed all-time-low reference line. Each line is labeled with its store and price at the end. Hovering, or using the arrow keys, shows every store's price at that snapshot.
- **Store toggles:** click a store to show or hide its line. The setting carries over between games, so you can compare, say, Steam vs GOG across the list. Stores with no recorded price for the game are disabled.
- **Table view** of the same data. Light and dark mode follow the OS. A `#app=<steam_app_id>` link opens a specific game.

- **Search any game:** the search box filters the leaderboard and also searches every Steam game (by title, app id, or a pasted store link). Picking a game the leaderboard doesn't show fetches it live and explains why it isn't listed, e.g. *"68% positive reviews (filter: 70%+)"*. **Check live prices** re-fetches the open game.

The chart only shows snapshots that have been taken, so the lines fill in over days and weeks of scheduled refreshes.

## Live lookup vs. the leaderboard

Ranking needs every candidate scored together, and Steam allows roughly one request per 1.5 s, so the **leaderboard is pre-collected** by the scheduled ingest. A **single game** is cheap to fetch on demand (2 CheapShark and 2 Steam calls, about 1–2 s), so search falls back to a live lookup ([lookup.py](lookup.py)):

1. Fetch Steam metadata and its own live price, all-store prices and the all-time low from CheapShark, and the review counts.
2. Store them through the same writers the ingester uses, then score through the same `buried_gem_scores` view: one pipeline, one formula.
3. Reuse stored data younger than 6 hours. "Check live prices" forces a refresh but is ignored within 15 minutes, which protects the store APIs.

Every game someone looks up is tracked from then on, so the catalog grows with use.

## Automatic refresh

[.github/workflows/ingest.yml](.github/workflows/ingest.yml) runs `init-db` and `ingest --with-xbox` every 6 hours against the production database (and on demand from the Actions tab → *Refresh deals* → *Run workflow*). It needs one repository secret, `DATABASE_URL`, set to the Neon connection string. Runs after the first are quick, since Steam metadata is cached for 7 days. GitHub pauses scheduled workflows after 60 days without repository activity; re-enable it from the Actions tab if that happens.

## API

| Endpoint | Description |
|---|---|
| `GET /gems?genre=&min_discount=75&min_positive=70&min_reviews=500&limit=25` | Leaderboard (per-genre DENSE_RANK when `genre` is set) |
| `GET /gems/{steam_app_id}/history` | Game info, all-time low, per-store price series, review series |
| `GET /genres` | Genres with game counts |
| `GET /stores` | Tracked stores |
| `GET /search?q=` | Tracked games matching a title / app id / store URL, then untracked Steam games |
| `POST /gems/{steam_app_id}/refresh?force=` | Live lookup: fetch, store and score one game |
| `GET /` | Web frontend |
| `GET /health` | DB connectivity |

**Deploying:** set `DATABASE_URL` to a Neon/Supabase connection string (`?sslmode=require`), run `python main.py init-db` once against it, and deploy with `vercel` ([vercel.json](vercel.json) routes everything to `api.py`). Run ingestion separately on a schedule, since it is too long for a serverless function.

## Data sources and limits

- **CheapShark:** deal discovery, current prices for Steam/GOG/Epic (`/games?ids=`, 25 per call) and the all-time cross-store low. It requires a descriptive `User-Agent`, which the client sends.
- **Steam Storefront** (`/api/appdetails`, `/api/featuredcategories`, `/api/featured`): metadata, genres, promoted lists. Requests are spaced 1.5 s apart; metadata is re-fetched only if older than 7 days.
- **Steam Reviews** (`/appreviews/<id>?json=1`): review counts. This endpoint sometimes redirects (HTTP 302) depending on region. After 3 consecutive failures a circuit breaker switches to CheapShark's mirrored Steam rating data for the rest of the run; `review_snapshots.source` records which was used.
- **Xbox (Microsoft Store catalog):** no shared ID with Steam, so games are matched by title: an exact normalized title, or "*title* + edition words" (e.g. *Hollow Knight → Voidheart Edition*, but not *Silksong*). Matches, and misses, are cached for 7 days in `store_listings`. An edition match can price a different SKU than Steam's base game.
- **Featured lists** cover a few dozen titles, so most deals are "not featured". In practice the ranking is driven by discount × quality × popularity, with promoted games pushed down.
- Prices are USD (`cc=us` / `market=US`).
