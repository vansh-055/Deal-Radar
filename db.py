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


def database_url() -> str:
    return os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL)


def connect() -> psycopg.Connection:
    """Autocommit connection; group writes with explicit `conn.transaction()` blocks."""
    return psycopg.connect(database_url(), autocommit=True, row_factory=dict_row)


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
