#!/usr/bin/env python
"""Seed desired_state rows and bump revisions for the reconciliation POC.

Usage:
    uv run python scripts/seed_desired_state.py add region_a region_b region_c
    uv run python scripts/seed_desired_state.py bump region_a
    uv run python scripts/seed_desired_state.py bump region_a --config '{"updated": true}'
"""

import argparse
import sys

from dagster_reconciliation_poc.state_store import StateStore


def cmd_add(store: StateStore, region_ids: list[str], config: str) -> None:
    for region_id in region_ids:
        store.upsert_desired(region_id, config, revision=1)
        print(f"  added {region_id} (revision=1)")


def cmd_bump(store: StateStore, region_ids: list[str], config: str) -> None:
    for region_id in region_ids:
        existing = store.get_desired(region_id)
        if not existing:
            print(f"  {region_id} not found — use 'add' first", file=sys.stderr)
            continue
        store.upsert_desired(region_id, config)
        updated = store.get_desired(region_id)
        print(f"  bumped {region_id} → revision={updated['revision']}")


def main():
    parser = argparse.ArgumentParser(description="Seed desired_state for the POC")
    parser.add_argument("command", choices=["add", "bump"])
    parser.add_argument("region_ids", nargs="+")
    parser.add_argument("--config", default="{}", help="JSON config string")
    parser.add_argument("--db", default="state.db", help="SQLite DB path")
    args = parser.parse_args()

    store = StateStore(db_path=args.db)

    if args.command == "add":
        cmd_add(store, args.region_ids, args.config)
    elif args.command == "bump":
        cmd_bump(store, args.region_ids, args.config)


if __name__ == "__main__":
    main()
