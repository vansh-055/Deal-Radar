-- =====================================================================
-- Buried-Gem Deal Discovery Engine — PostgreSQL schema (3NF)
-- Idempotent: safe to run repeatedly (`python main.py init-db`).
-- =====================================================================

-- ---------------------------------------------------------------------
-- stores: one row per storefront we price-check.
-- store_id reuses CheapShark's storeID so ingested rows need no mapping;
-- non-CheapShark stores (Xbox) use ids >= 1000 to avoid collisions.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS stores (
    store_id    INTEGER     PRIMARY KEY,
    store_name  TEXT        NOT NULL UNIQUE,
    source      TEXT        NOT NULL CHECK (source IN ('cheapshark', 'microsoft')),
    is_active   BOOLEAN     NOT NULL DEFAULT TRUE
);

INSERT INTO stores (store_id, store_name, source) VALUES
    (1,    'Steam',            'cheapshark'),
    (7,    'GOG',              'cheapshark'),
    (25,   'Epic Games Store', 'cheapshark'),
    (1001, 'Xbox (Microsoft Store)', 'microsoft')
ON CONFLICT (store_id) DO NOTHING;

-- ---------------------------------------------------------------------
-- games: the Steam app is the canonical identity of a game.
-- `developer` / `publisher` hold the primary (first-listed) credit, keeping
-- the column atomic (1NF) instead of a comma-joined list.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS games (
    steam_app_id        INTEGER     PRIMARY KEY CHECK (steam_app_id > 0),
    title               TEXT        NOT NULL,
    release_date        DATE,
    developer           TEXT,
    publisher           TEXT,
    is_free             BOOLEAN     NOT NULL DEFAULT FALSE,
    cheapshark_game_id  INTEGER,
    metadata_updated_at TIMESTAMPTZ          -- NULL = never enriched from Steam
);
CREATE INDEX IF NOT EXISTS idx_games_metadata_updated ON games (metadata_updated_at);

-- ---------------------------------------------------------------------
-- genres + game_genres: many-to-many, so genre names are stored once.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS genres (
    genre_id    INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        TEXT    NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS game_genres (
    steam_app_id INTEGER NOT NULL REFERENCES games (steam_app_id) ON DELETE CASCADE,
    genre_id     INTEGER NOT NULL REFERENCES genres (genre_id)    ON DELETE CASCADE,
    PRIMARY KEY (steam_app_id, genre_id)
);
-- PK covers lookups by game; this covers "all games in genre X".
CREATE INDEX IF NOT EXISTS idx_game_genres_genre ON game_genres (genre_id, steam_app_id);

-- ---------------------------------------------------------------------
-- price_snapshots: append-only time series, one row per game x store x run.
-- discount_pct is a GENERATED column: it is fully determined by
-- (sale_price, normal_price), so storing it as an independent, writable
-- value would create a transitive dependency (3NF violation) and risk
-- drift. Generated = derived on write, never inconsistent.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS price_snapshots (
    snapshot_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    steam_app_id INTEGER       NOT NULL REFERENCES games (steam_app_id) ON DELETE CASCADE,
    store_id     INTEGER       NOT NULL REFERENCES stores (store_id),
    sale_price   NUMERIC(10,2) NOT NULL CHECK (sale_price >= 0),
    normal_price NUMERIC(10,2) NOT NULL CHECK (normal_price >= 0),
    discount_pct NUMERIC(5,2)  GENERATED ALWAYS AS (
        CASE WHEN normal_price > 0
             THEN GREATEST(0, ROUND((1 - sale_price / normal_price) * 100, 2))
             ELSE 0 END
    ) STORED,
    deal_rating  NUMERIC(4,1)  CHECK (deal_rating BETWEEN 0 AND 10),  -- CheapShark's rating, if listed
    captured_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    UNIQUE (steam_app_id, store_id, captured_at)
);
CREATE INDEX IF NOT EXISTS idx_price_app_captured
    ON price_snapshots (steam_app_id, captured_at DESC);
CREATE INDEX IF NOT EXISTS idx_price_app_store_captured
    ON price_snapshots (steam_app_id, store_id, captured_at DESC);

-- ---------------------------------------------------------------------
-- review_snapshots: time series of Steam review counts.
-- `source` records whether counts came from Steam's reviews API or the
-- CheapShark fallback (which mirrors Steam's numbers).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS review_snapshots (
    review_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    steam_app_id      INTEGER     NOT NULL REFERENCES games (steam_app_id) ON DELETE CASCADE,
    positive_reviews  INTEGER     NOT NULL CHECK (positive_reviews >= 0),
    negative_reviews  INTEGER     NOT NULL CHECK (negative_reviews >= 0),
    review_score_desc TEXT,
    source            TEXT        NOT NULL DEFAULT 'steam' CHECK (source IN ('steam', 'cheapshark')),
    captured_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_review_app_captured
    ON review_snapshots (steam_app_id, captured_at DESC);

-- ---------------------------------------------------------------------
-- featured_snapshots: which games Steam is actively promoting
-- (front-page capsules, Specials, Top Sellers, Daily Deal, ...).
-- Featured games are ranked LOWER: the engine surfaces strong deals
-- that are NOT getting the spotlight.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS featured_snapshots (
    steam_app_id INTEGER     NOT NULL REFERENCES games (steam_app_id) ON DELETE CASCADE,
    category     TEXT        NOT NULL,
    captured_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (steam_app_id, category, captured_at)
);
CREATE INDEX IF NOT EXISTS idx_featured_captured ON featured_snapshots (captured_at DESC, steam_app_id);

-- ---------------------------------------------------------------------
-- historical_lows: CheapShark's all-time cheapest price across every store.
-- Seeds the "historical low" signal before we have our own long history.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS historical_lows (
    steam_app_id INTEGER       PRIMARY KEY REFERENCES games (steam_app_id) ON DELETE CASCADE,
    lowest_price NUMERIC(10,2) NOT NULL CHECK (lowest_price >= 0),
    achieved_at  TIMESTAMPTZ,
    captured_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- store_listings: maps a game to its product id on stores that have no
-- Steam id link (Xbox). external_id NULL = searched, no confident match
-- (cached so we do not re-search every run).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS store_listings (
    steam_app_id  INTEGER     NOT NULL REFERENCES games (steam_app_id) ON DELETE CASCADE,
    store_id      INTEGER     NOT NULL REFERENCES stores (store_id),
    external_id   TEXT,
    matched_title TEXT,
    checked_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (steam_app_id, store_id)
);
