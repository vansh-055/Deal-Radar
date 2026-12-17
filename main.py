"""CLI: python main.py {init-db | ingest | top-gems | history}"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from decimal import Decimal

import db
import ingest


def _fmt(value) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "yes" if value else ""
    if isinstance(value, Decimal):
        return f"{value:.2f}" if value != value.to_integral() else f"{value:.0f}"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def print_table(rows: list[dict], columns: list[tuple[str, str, int]]) -> None:
    """columns = [(key, header, max_width)]"""
    if not rows:
        print("(no results)")
        return
    cells = [[_fmt(r.get(k))[:w] for k, _, w in columns] for r in rows]
    widths = [max(len(h), *(len(c[i]) for c in cells)) for i, (_, h, _) in enumerate(columns)]
    print("  ".join(h.ljust(widths[i]) for i, (_, h, _) in enumerate(columns)))
    print("  ".join("-" * w for w in widths))
    for c in cells:
        print("  ".join(v.ljust(widths[i]) for i, v in enumerate(c)))


GEM_COLUMNS = [
    ("buried_gem_score", "score", 6),
    ("title", "title", 38),
    ("discount_pct", "off%", 5),
    ("sale_price", "price", 7),
    ("best_store", "store", 16),
    ("steam_price", "steam$", 7),
    ("historical_min", "low$", 7),
    ("positive_pct", "pos%", 5),
    ("total_reviews", "reviews", 10),
    ("is_featured", "featured", 8),
]


def cmd_init_db(args) -> None:
    with db.connect() as conn:
        db.init_db(conn)
    print(f"Schema + scoring view ready ({db.database_url().split('@')[-1]})")


def cmd_ingest(args) -> None:
    store_ids = []
    for token in args.stores.split(","):
        token = token.strip().lower()
        store_ids.append(int(token) if token.isdigit() else ingest.STORE_IDS[token])
    cfg = ingest.IngestConfig(
        store_ids=store_ids,
        upper_price=args.upper_price,
        max_pages=args.max_pages,
        enrich_limit=args.limit,
        with_xbox=args.with_xbox,
        review_ttl_hours=args.review_ttl_hours,
    )
    with db.connect() as conn:
        summary = ingest.run(conn, cfg)
    print(json.dumps(summary))


def cmd_top_gems(args) -> None:
    params = {"genre": args.genre, "min_discount": args.min_discount,
              "min_reviews": args.min_reviews, "min_positive": args.min_positive, "limit": args.limit}
    with db.connect() as conn:
        if args.genre:  # per-genre DENSE_RANK leaderboard
            rows = db.query(conn, "top_gems_by_genre", params)[: args.limit]
            columns = [("genre_rank", "#", 3)] + GEM_COLUMNS
        else:
            rows = db.query(conn, "top_gems", params)
            columns = GEM_COLUMNS + [("genres", "genres", 30)]
    if args.json:
        print(json.dumps(rows, default=str, indent=2))
    else:
        print_table(rows, columns)


def cmd_history(args) -> None:
    with db.connect() as conn:
        rows = db.query(conn, "price_history", {"steam_app_id": args.steam_app_id})
    print_table(rows, [("captured_at", "captured_at", 25), ("store_name", "store", 22),
                       ("sale_price", "price", 8), ("normal_price", "normal", 8),
                       ("discount_pct", "off%", 6), ("running_low", "low", 8)])


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Buried-Gem Deal Discovery Engine")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("init-db", help="create tables, indexes and the scoring view").set_defaults(func=cmd_init_db)

    i = sub.add_parser("ingest", help="fetch deals, prices, Steam metadata and reviews")
    i.add_argument("--stores", default="steam,gog,epic", help="comma list of names or CheapShark ids")
    i.add_argument("--upper-price", type=float, default=60)
    i.add_argument("--max-pages", type=int, default=20, help="CheapShark pages of 60 deals, per store")
    i.add_argument("--limit", type=int, default=None, help="max games to enrich from Steam this run")
    i.add_argument("--review-ttl-hours", type=int, default=24)
    i.add_argument("--with-xbox", action="store_true", help="also match + price games on the Microsoft Store")
    i.set_defaults(func=cmd_ingest)

    t = sub.add_parser("top-gems", help="rank buried gems")
    t.add_argument("--genre", default=None, help="e.g. Action, RPG, Indie (case-insensitive)")
    t.add_argument("--min-discount", type=float, default=75)
    t.add_argument("--min-reviews", type=int, default=500, help="ignore games with fewer reviews")
    t.add_argument("--min-positive", type=float, default=70, help="minimum %% positive reviews")
    t.add_argument("--limit", type=int, default=25)
    t.add_argument("--json", action="store_true")
    t.set_defaults(func=cmd_top_gems)

    h = sub.add_parser("history", help="price history for one game")
    h.add_argument("steam_app_id", type=int)
    h.set_defaults(func=cmd_history)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
    for noisy in ("urllib3", "psycopg"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    try:
        args.func(args)
    except KeyboardInterrupt:
        print("\ninterrupted — data saved so far is committed", file=sys.stderr)
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
