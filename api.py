"""Minimal FastAPI backend. Local: `uvicorn api:app --reload`. Deploys to Vercel (see vercel.json)."""
from __future__ import annotations

from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse

import db
import lookup
from ingest import UpstreamError

STATIC = Path(__file__).resolve().parent / "static"

app = FastAPI(
    title="Buried-Gem Deal Discovery API",
    description="Popular, well-reviewed games on deep discount that Steam isn't spotlighting.",
    version="1.0.0",
)


@app.get("/", include_in_schema=False)
def frontend() -> FileResponse:
    return FileResponse(STATIC / "index.html")


@app.get("/health")
def health() -> JSONResponse:
    """DB connectivity. Reports the env var *name* and error *type* only, never the URL or message."""
    source = db.database_url_source()
    try:
        with db.connect() as conn:
            conn.execute("SELECT 1")
    except Exception as exc:  # noqa: BLE001 - diagnostic endpoint
        return JSONResponse(status_code=503, content={
            "status": "error", "database_url_var": source, "error": type(exc).__name__})
    return JSONResponse({"status": "ok", "database_url_var": source})


@app.get("/gems")
def gems(
    genre: str | None = Query(None, description="Genre name, case-insensitive"),
    min_discount: float = Query(75, ge=0, le=100),
    min_reviews: int = Query(500, ge=0),
    min_positive: float = Query(70, ge=0, le=100, description="Minimum % positive reviews"),
    limit: int = Query(25, ge=1, le=200),
) -> list[dict]:
    params = {"genre": genre, "min_discount": min_discount, "min_reviews": min_reviews,
              "min_positive": min_positive, "limit": limit}
    with db.connect() as conn:
        if genre:
            return db.query(conn, "top_gems_by_genre", params)[:limit]
        return db.query(conn, "top_gems", params)


@app.get("/gems/{steam_app_id}/history")
def gem_history(steam_app_id: int) -> dict:
    params = {"steam_app_id": steam_app_id}
    with db.connect() as conn:
        game = db.query(conn, "game_summary", params)
        if not game:
            raise HTTPException(status_code=404, detail="game not tracked")
        return {
            "game": game[0],
            "prices": db.query(conn, "price_history", params),
            "reviews": db.query(conn, "review_history", params),
        }


@app.get("/genres")
def genres() -> list[dict]:
    with db.connect() as conn:
        return db.query(conn, "genres")


@app.get("/stores")
def stores() -> list[dict]:
    with db.connect() as conn:
        return db.query(conn, "stores")


@app.get("/search")
def search(q: str = Query(..., min_length=2, max_length=100, description="Title, Steam app id or store URL"),
           limit: int = Query(10, ge=1, le=25)) -> list[dict]:
    """Tracked games first, then untracked Steam games that can be fetched live."""
    with db.connect() as conn:
        return lookup.search(conn, q, limit)


@app.post("/gems/{steam_app_id}/refresh")
def refresh(steam_app_id: int, force: bool = False) -> dict:
    """Fetch live prices/reviews for one game (if stale), store them, and return its score."""
    with db.connect() as conn:
        try:
            return lookup.lookup(conn, steam_app_id, force=force)
        except lookup.GameNotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except UpstreamError as exc:
            raise HTTPException(status_code=502, detail="Store APIs are not responding, try again shortly") from exc
