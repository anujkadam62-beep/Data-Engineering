"""Initialize the SQLite database with sample personas, metadata, and analytics data."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from abac.database import DEFAULT_DB_PATH, DatabaseManager


def main() -> None:
    parser = argparse.ArgumentParser(description="Initialize ABAC sample SQLite database.")
    parser.add_argument(
        "--db-path",
        default=str(DEFAULT_DB_PATH),
        help="Path to SQLite database file (default: data/sample_data.db).",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Reset existing sample tables and re-seed fresh data.",
    )
    args = parser.parse_args()

    db = DatabaseManager(args.db_path)
    db.seed_sample_data(reset=args.reset)
    print(f"Database initialized successfully at: {db.db_path}")
    print(f"Users seeded: {len(db.list_users())}")
    print(f"Resources seeded: {len(db.list_resources())}")


if __name__ == "__main__":
    main()
