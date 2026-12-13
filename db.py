"""Database helpers: connection, named-query loading, schema init."""
from __future__ import annotations

import os
import re
from functools import lru_cache
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

try:  # optional: load DATABASE_URL from a local .env
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass

ROOT = Path(__file__).resolve().parent
DEFAULT_DATABASE_URL = "postgresql://gems:gems@localhost:5433/gems"
_NAME_MARKER = re.compile(r"^--\s*name:\s*(\w+)\s*$", re.MULTILINE)


_URL_VARS = ("DATABASE_URL", "POSTGRES_URL", "DATABASE_URL_UNPOOLED", "POSTGRES_URL_NON_POOLING")


def database_url_source() -> str | None:
    """Name of the env var holding the connection string (hosting integrations may prefix it)."""
    for name in _URL_VARS:
        if os.environ.get(name):
            return name
    for name, value in os.environ.items():  # e.g. STORAGE_DATABASE_URL from a prefixed integration
        if name.endswith(("_DATABASE_URL", "_POSTGRES_URL")) and value.startswith("postgres"):
            return name
    return None


def database_url() -> str:
    source = database_url_source()
    if source:
        return os.environ[source]
    if os.environ.get("VERCEL"):
        raise RuntimeError("No database URL env var is set on this deployment (expected DATABASE_URL)")
    return DEFAULT_DATABASE_URL


def connect() -> psycopg.Connection:
    """Autocommit connection; group writes with explicit `conn.transaction()` blocks."""
    # prepare_threshold=None: no server-side prepared statements, safe behind poolers (Neon/PgBouncer).
    return psycopg.connect(database_url(), autocommit=True, row_factory=dict_row, prepare_threshold=None)


@lru_cache(maxsize=1)
def queries() -> dict[str, str]:
    """Parse queries.sql into {name: sql} using `-- name: <id>` markers."""
    text = (ROOT / "queries.sql").read_text()
    parts = _NAME_MARKER.split(text)
    # parts = [preamble, name1, body1, name2, body2, ...]
    return {name: body.strip().rstrip(";") for name, body in zip(parts[1::2], parts[2::2])}


def query(conn: psycopg.Connection, name: str, params: dict | None = None) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(queries()[name], params or {})
        return cur.fetchall()


def init_db(conn: psycopg.Connection) -> None:
    schema = (ROOT / "schema.sql").read_text()
    with conn.transaction():
        conn.execute(schema)
        # Drop first so changed scoring columns never hit "cannot change view column" errors.
        conn.execute("DROP VIEW IF EXISTS buried_gem_scores")
        conn.execute(queries()["buried_gem_scores"])
