#!/usr/bin/env python
"""Show desired vs current state side-by-side.

Usage:
    uv run python scripts/show_state.py
    uv run python scripts/show_state.py --db state.db
"""

import argparse

from dagster_reconciliation_poc.state_store import StateStore


def main():
    parser = argparse.ArgumentParser(description="Show reconciliation state")
    parser.add_argument("--db", default="state.db", help="SQLite DB path")
    args = parser.parse_args()

    store = StateStore(db_path=args.db)
    rows = store.get_all_state()

    if not rows:
        print("No regions in desired_state.")
        return

    print(f"{'region_id':<15} {'revision':>8} {'applied':>8} {'status':<10} {'last_run_at'}")
    print("-" * 65)
    for r in rows:
        rev = r["revision"]
        applied = r["applied_revision"]
        status = "current" if applied >= rev else "STALE"
        last_run = r.get("last_run_at") or "—"
        print(f"{r['region_id']:<15} {rev:>8} {applied:>8} {status:<10} {last_run}")

    stale = store.get_stale_regions()
    print(f"\n{len(stale)} stale region(s)")


if __name__ == "__main__":
    main()
