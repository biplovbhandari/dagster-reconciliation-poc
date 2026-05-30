import sqlite3
from datetime import datetime, timezone


class StateStore:
    def __init__(self, db_path: str = "state.db"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS desired_state (
                    region_id   TEXT PRIMARY KEY,
                    config      TEXT NOT NULL DEFAULT '{}',
                    revision    INTEGER NOT NULL DEFAULT 1
                );

                CREATE TABLE IF NOT EXISTS current_state (
                    region_id         TEXT PRIMARY KEY,
                    applied_revision  INTEGER NOT NULL DEFAULT 0,
                    last_run_at       TEXT
                );
            """)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def upsert_desired(self, region_id: str, config: str = "{}", revision: int | None = None):
        with self._connect() as conn:
            existing = conn.execute(
                "SELECT revision FROM desired_state WHERE region_id = ?",
                (region_id,),
            ).fetchone()

            if existing:
                new_rev = revision if revision is not None else existing["revision"] + 1
                conn.execute(
                    "UPDATE desired_state SET config = ?, revision = ? WHERE region_id = ?",
                    (config, new_rev, region_id),
                )
            else:
                new_rev = revision if revision is not None else 1
                conn.execute(
                    "INSERT INTO desired_state (region_id, config, revision) VALUES (?, ?, ?)",
                    (region_id, config, new_rev),
                )

    def get_desired(self, region_id: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM desired_state WHERE region_id = ?", (region_id,)
            ).fetchone()
            return dict(row) if row else None

    def get_current(self, region_id: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM current_state WHERE region_id = ?", (region_id,)
            ).fetchone()
            return dict(row) if row else None

    def get_stale_regions(self) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT d.region_id, d.config, d.revision,
                       COALESCE(c.applied_revision, 0) AS applied_revision
                FROM desired_state d
                LEFT JOIN current_state c ON d.region_id = c.region_id
                WHERE c.applied_revision IS NULL
                   OR c.applied_revision < d.revision
            """).fetchall()
            return [dict(r) for r in rows]

    def update_current(self, region_id: str, applied_revision: int):
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            conn.execute(
                """INSERT INTO current_state (region_id, applied_revision, last_run_at)
                   VALUES (?, ?, ?)
                   ON CONFLICT(region_id)
                   DO UPDATE SET applied_revision = excluded.applied_revision,
                                 last_run_at = excluded.last_run_at""",
                (region_id, applied_revision, now),
            )

    def get_all_state(self) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT d.region_id, d.config, d.revision,
                       COALESCE(c.applied_revision, 0) AS applied_revision,
                       c.last_run_at
                FROM desired_state d
                LEFT JOIN current_state c ON d.region_id = c.region_id
                ORDER BY d.region_id
            """).fetchall()
            return [dict(r) for r in rows]
