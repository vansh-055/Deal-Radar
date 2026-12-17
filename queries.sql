-- =====================================================================
-- Buried-Gem Deal Discovery Engine — analytics & scoring (raw SQL)
--
-- Blocks are separated by `-- name: <id>` markers and loaded by db.py.
-- Parameterized blocks use psycopg placeholders: %(param)s.
--
-- Scoring idea: rank POPULAR, WELL-REVIEWED games with DEEP discounts
-- that Steam is NOT promoting. More reviews = more proven = better;
-- featured games are not removed, just ranked lower.
-- =====================================================================


-- name: buried_gem_scores
-- One row per game: best current offer across tracked stores + score.
-- Created as a view by `init-db`; every query below reads from it.
CREATE OR REPLACE VIEW buried_gem_scores AS
WITH params AS (
    SELECT
        0.30::float8              AS w_discount,      -- how deep is the cut
        0.25::float8              AS w_quality,       -- Wilson lower bound of % positive
        0.30::float8              AS w_popularity,    -- log-scaled review volume
        0.15::float8              AS w_hist_low,      -- closeness to all-time low (graded)
        0.60::float8              AS featured_mult,   -- penalty for games Steam is promoting
        1.96::float8              AS z,               -- 95% confidence for Wilson
        100::float8               AS popularity_floor, -- reviews at which popularity starts counting
        1000000::float8           AS popularity_cap,  -- reviews at which popularity maxes out
        1.05::numeric             AS hist_low_slack,  -- "within 5% of historical low"
        INTERVAL '48 hours'       AS price_freshness, -- ignore offers not seen recently
        INTERVAL '14 days'        AS featured_window  -- "featured during this sale"
),

-- 1) Every price snapshot, annotated with window functions.
price_ranked AS (
    SELECT
        ps.*,
        ROW_NUMBER()   OVER (PARTITION BY ps.steam_app_id, ps.store_id
                             ORDER BY ps.captured_at DESC)          AS rn,
        MIN(ps.sale_price) OVER (PARTITION BY ps.steam_app_id)      AS observed_min,
        PERCENT_RANK() OVER (PARTITION BY ps.steam_app_id
                             ORDER BY ps.sale_price)                AS price_percentile
    FROM price_snapshots ps
),

-- 2) Latest offer per (game, store), only if seen recently.
current_offers AS (
    SELECT pr.*
    FROM price_ranked pr
    CROSS JOIN params p
    WHERE pr.rn = 1
      AND pr.captured_at >= now() - p.price_freshness
),

-- 3) Pick the cheapest current store per game.
best_offer AS (
    SELECT
        co.*,
        s.store_name,
        ROW_NUMBER() OVER (PARTITION BY co.steam_app_id
                           ORDER BY co.sale_price, co.discount_pct DESC, co.store_id) AS best_rn,
        COUNT(*)     OVER (PARTITION BY co.steam_app_id)                              AS stores_compared
    FROM current_offers co
    JOIN stores s USING (store_id)
),

-- 4) Latest review snapshot per game (dedupe with ROW_NUMBER).
latest_review AS (
    SELECT rs.*,
           ROW_NUMBER() OVER (PARTITION BY rs.steam_app_id ORDER BY rs.captured_at DESC) AS rn
    FROM review_snapshots rs
),

-- 5) Was the game in any Steam spotlight list during the window?
featured_recent AS (
    SELECT fs.steam_app_id,
           COUNT(DISTINCT fs.category)       AS featured_categories,
           MAX(fs.captured_at)               AS last_featured_at
    FROM featured_snapshots fs
    CROSS JOIN params p
    WHERE fs.captured_at >= now() - p.featured_window
    GROUP BY fs.steam_app_id
),

base AS (
    SELECT
        g.steam_app_id,
        g.title,
        g.release_date,
        g.developer,
        b.store_id                                   AS best_store_id,
        b.store_name                                 AS best_store,
        b.sale_price,
        b.normal_price,
        b.discount_pct,
        b.deal_rating,
        b.stores_compared,
        steam.sale_price                             AS steam_price,
        LEAST(b.observed_min, hl.lowest_price)       AS historical_min,  -- LEAST ignores NULLs
        b.price_percentile,
        COALESCE(r.positive_reviews, 0)              AS positive_reviews,
        COALESCE(r.negative_reviews, 0)              AS negative_reviews,
        COALESCE(r.positive_reviews + r.negative_reviews, 0)::float8 AS n_reviews,
        r.review_score_desc,
        f.featured_categories IS NOT NULL            AS is_featured,
        f.last_featured_at
    FROM best_offer b
    JOIN games g ON g.steam_app_id = b.steam_app_id
    LEFT JOIN latest_review r     ON r.steam_app_id = b.steam_app_id AND r.rn = 1
    LEFT JOIN historical_lows hl  ON hl.steam_app_id = b.steam_app_id
    LEFT JOIN featured_recent f   ON f.steam_app_id = b.steam_app_id
    LEFT JOIN current_offers steam ON steam.steam_app_id = b.steam_app_id AND steam.store_id = 1
    WHERE b.best_rn = 1
      AND NOT g.is_free
),

-- 6) Normalize each signal into [0, 1].
components AS (
    SELECT
        base.*,
        CASE WHEN n_reviews > 0 THEN positive_reviews / n_reviews END AS positive_ratio,
        (discount_pct / 100.0)::float8                                AS discount_component,
        -- Wilson score lower bound: penalizes small samples (9/10 < 950/1000).
        CASE WHEN n_reviews > 0 THEN
            (  (positive_reviews / n_reviews) + p.z * p.z / (2 * n_reviews)
             - p.z * SQRT( ((positive_reviews / n_reviews) * (1 - positive_reviews / n_reviews)
                            + p.z * p.z / (4 * n_reviews)) / n_reviews )
            ) / (1 + p.z * p.z / n_reviews)
        ELSE 0 END                                                    AS quality_component,
        -- Popularity: more reviews = more proven. Log scale so 1M doesn't dwarf 50k.
        -- Starts at 100 reviews so tiny games don't collect half the points for free.
        GREATEST(0, LEAST(1, LN(GREATEST(n_reviews, 1) / p.popularity_floor)
                           / LN(p.popularity_cap / p.popularity_floor))) AS popularity_component,
        (sale_price <= historical_min * p.hist_low_slack)            AS at_historical_low,
        -- Closeness to the all-time low: 1 at/below the low, sliding to 0 at 2x the low.
        CASE WHEN historical_min > 0 AND sale_price > 0 THEN
            GREATEST(0, LEAST(1, (historical_min / sale_price - 0.5) / 0.5))::float8
        ELSE 0 END                                                    AS hist_low_component
    FROM base
    CROSS JOIN params p
)

SELECT
    c.steam_app_id,
    c.title,
    c.release_date,
    c.developer,
    c.best_store_id,
    c.best_store,
    c.sale_price,
    c.normal_price,
    c.discount_pct,
    c.steam_price,
    c.stores_compared,
    c.historical_min,
    ROUND(c.price_percentile::numeric, 3)                     AS price_percentile,
    c.at_historical_low,
    c.positive_reviews,
    c.negative_reviews,
    c.n_reviews::bigint                                       AS total_reviews,
    ROUND((c.positive_ratio * 100)::numeric, 1)               AS positive_pct,
    c.review_score_desc,
    ROUND(c.quality_component::numeric, 4)                    AS wilson_lower_bound,
    c.is_featured,
    c.last_featured_at,
    ROUND((100 * (
          p.w_discount   * c.discount_component
        + p.w_quality    * c.quality_component
        + p.w_popularity * c.popularity_component
        + p.w_hist_low   * GREATEST(c.hist_low_component, CASE WHEN c.at_historical_low THEN 1 ELSE 0 END)
    ) * CASE WHEN c.is_featured THEN p.featured_mult ELSE 1 END)::numeric, 2) AS buried_gem_score,
    ROUND(c.hist_low_component::numeric, 3)                   AS hist_low_closeness
FROM components c
CROSS JOIN params p;


-- name: top_gems
-- Overall leaderboard. Params: genre (text|null), min_discount, min_reviews, min_positive, limit.
SELECT
    s.*,
    (SELECT string_agg(ge.name, ', ' ORDER BY ge.name)
       FROM game_genres gg JOIN genres ge USING (genre_id)
      WHERE gg.steam_app_id = s.steam_app_id)                  AS genres
FROM buried_gem_scores s
WHERE s.discount_pct >= %(min_discount)s
  AND s.total_reviews >= %(min_reviews)s
  AND s.positive_pct >= %(min_positive)s
  AND (%(genre)s::text IS NULL OR EXISTS (
        SELECT 1 FROM game_genres gg JOIN genres ge USING (genre_id)
         WHERE gg.steam_app_id = s.steam_app_id AND ge.name ILIKE %(genre)s::text))
ORDER BY s.buried_gem_score DESC, s.total_reviews DESC
LIMIT %(limit)s;


-- name: top_gems_by_genre
-- Top 25 buried gems per genre via DENSE_RANK (ties share a rank).
-- Params: genre (text|null = every genre), min_discount, min_reviews, min_positive.
WITH ranked AS (
    SELECT
        ge.genre_id,
        ge.name AS genre,
        s.*,
        DENSE_RANK() OVER (PARTITION BY ge.genre_id
                           ORDER BY s.buried_gem_score DESC) AS genre_rank
    FROM buried_gem_scores s
    JOIN game_genres gg ON gg.steam_app_id = s.steam_app_id
    JOIN genres ge      ON ge.genre_id = gg.genre_id
    WHERE s.discount_pct >= %(min_discount)s
      AND s.total_reviews >= %(min_reviews)s
      AND s.positive_pct >= %(min_positive)s
)
SELECT *
FROM ranked
WHERE genre_rank <= 25
  AND (%(genre)s::text IS NULL OR genre ILIKE %(genre)s::text)
ORDER BY genre, genre_rank, total_reviews DESC;


-- name: gem_by_id
-- One scored game (any filters ignored). Params: steam_app_id.
SELECT s.*,
       (SELECT string_agg(ge.name, ', ' ORDER BY ge.name)
          FROM game_genres gg JOIN genres ge USING (genre_id)
         WHERE gg.steam_app_id = s.steam_app_id) AS genres
FROM buried_gem_scores s
WHERE s.steam_app_id = %(steam_app_id)s;


-- name: search_games
-- Tracked games that a store search returned (app_ids) or whose title matches.
-- Params: pattern (contains-match, LIKE-escaped), prefix (starts-with match), app_ids (int array), limit.
SELECT g.steam_app_id, g.title, s.buried_gem_score, s.sale_price, s.discount_pct,
       s.best_store, s.positive_pct, s.total_reviews
FROM games g
LEFT JOIN buried_gem_scores s USING (steam_app_id)
WHERE g.title ILIKE %(pattern)s OR g.steam_app_id = ANY(%(app_ids)s::int[])
ORDER BY (g.steam_app_id = ANY(%(app_ids)s::int[])) DESC, (g.title ILIKE %(prefix)s) DESC,
         s.total_reviews DESC NULLS LAST, g.title
LIMIT %(limit)s;


-- name: game_summary
-- Params: steam_app_id.
SELECT g.*,
       (SELECT string_agg(ge.name, ', ' ORDER BY ge.name)
          FROM game_genres gg JOIN genres ge USING (genre_id)
         WHERE gg.steam_app_id = g.steam_app_id) AS genres,
       hl.lowest_price AS all_time_low,
       hl.achieved_at  AS all_time_low_at
FROM games g
LEFT JOIN historical_lows hl USING (steam_app_id)
WHERE g.steam_app_id = %(steam_app_id)s;


-- name: price_history
-- Per-store price series with a running low and change vs previous snapshot.
-- Params: steam_app_id.
SELECT
    ps.captured_at,
    ps.store_id,
    s.store_name,
    ps.sale_price,
    ps.normal_price,
    ps.discount_pct,
    MIN(ps.sale_price) OVER (PARTITION BY ps.store_id ORDER BY ps.captured_at
                             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_low,
    ps.sale_price - LAG(ps.sale_price) OVER (PARTITION BY ps.store_id
                                             ORDER BY ps.captured_at)          AS change_vs_prev
FROM price_snapshots ps
JOIN stores s USING (store_id)
WHERE ps.steam_app_id = %(steam_app_id)s
ORDER BY ps.captured_at DESC, ps.sale_price;


-- name: review_history
-- Params: steam_app_id.
SELECT
    captured_at,
    positive_reviews,
    negative_reviews,
    positive_reviews + negative_reviews AS total_reviews,
    ROUND(100.0 * positive_reviews / NULLIF(positive_reviews + negative_reviews, 0), 1) AS positive_pct,
    review_score_desc,
    source
FROM review_snapshots
WHERE steam_app_id = %(steam_app_id)s
ORDER BY captured_at DESC;


-- name: stores
SELECT store_id, store_name FROM stores WHERE is_active ORDER BY store_id;


-- name: genres
SELECT ge.name, COUNT(gg.steam_app_id) AS games
FROM genres ge
LEFT JOIN game_genres gg USING (genre_id)
GROUP BY ge.name
ORDER BY games DESC, ge.name;
