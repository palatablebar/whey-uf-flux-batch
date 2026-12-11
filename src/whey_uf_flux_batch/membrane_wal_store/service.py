"""SQLite WAL persistence ledger with BEGIN IMMEDIATE optimistic revision fencing."""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import threading

from .contracts import (
    CommitReceipt,
    IdempotencyConflictError,
    INGEST_SESSION_TERMINAL_STATUSES,
    IngestSessionConflict,
    IngestSessionFinalized,
    IngestSessionNotFound,
    LedgerStats,
    RevisionConflictError,
    RevisionNotFoundError,
    RevisionSnapshot,
    RollbackReceipt,
    WithdrawalReceipt,
)

_SCHEMA_SQL = (
    "CREATE TABLE IF NOT EXISTS membrane_revisions (revision_id INTEGER PRIMARY KEY, "
    "parent_revision INTEGER NOT NULL, source_revision INTEGER NOT NULL, status TEXT NOT NULL, "
    "scheduler_json TEXT NOT NULL, profile_json TEXT NOT NULL, drift_json TEXT NOT NULL, created_ts INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS permeate_commits (batch_key TEXT PRIMARY KEY, "
    "revision_id INTEGER NOT NULL, payload_digest TEXT NOT NULL, sample_count INTEGER NOT NULL, "
    "status TEXT NOT NULL, summary_json TEXT NOT NULL, committed_ts INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS withdrawn_modules (withdrawal_key TEXT PRIMARY KEY, "
    "batch_key TEXT NOT NULL, housing_id TEXT NOT NULL, revision_id INTEGER NOT NULL, "
    "delta_json TEXT NOT NULL, withdrawn_ts INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS ingest_sessions (session_id TEXT PRIMARY KEY, "
    "batch_key TEXT NOT NULL, cutoff_ts INTEGER NOT NULL, expected_revision INTEGER NOT NULL, "
    "cip_stage INTEGER NOT NULL DEFAULT 0, committed_ts INTEGER NOT NULL DEFAULT 0, "
    "combine_policy TEXT NOT NULL DEFAULT 'auto', status TEXT NOT NULL, "
    "created_ts INTEGER NOT NULL, updated_ts INTEGER NOT NULL, chunk_count INTEGER NOT NULL DEFAULT 0, "
    "raw_frame_count INTEGER NOT NULL DEFAULT 0, pad_count INTEGER NOT NULL DEFAULT 0, "
    "canonical_digest TEXT, final_revision INTEGER, result_json TEXT)",
    "CREATE TABLE IF NOT EXISTS ingest_chunks (session_id TEXT NOT NULL, "
    "chunk_id TEXT NOT NULL, chunk_index INTEGER, frame_count INTEGER NOT NULL, "
    "pad_count INTEGER NOT NULL, payload_digest TEXT NOT NULL, received_ts INTEGER NOT NULL, "
    "frames_json TEXT NOT NULL, PRIMARY KEY (session_id, chunk_id))",
    "CREATE INDEX IF NOT EXISTS idx_ingest_chunks_order "
    "ON ingest_chunks(session_id, chunk_index)",
)


def _cjson(payload: dict[str, object]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


class MembraneWalStore:
    """Thread-safe SQLite WAL store for membrane revisions, commits, and withdrawals."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        initial_scheduler: dict[str, object] | None = None,
        initial_profile: dict[str, object] | None = None,
        initial_drift: dict[str, object] | None = None,
    ) -> None:
        self._db_path = str(db_path)
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self._db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        mode_row = self._conn.execute("PRAGMA journal_mode=WAL;").fetchone()
        self._journal_mode = str(mode_row[0]).lower() if mode_row else "unknown"
        for pragma in ("PRAGMA synchronous=NORMAL;", "PRAGMA foreign_keys=ON;", "PRAGMA busy_timeout=5000;"):
            self._conn.execute(pragma)
        with self._lock:
            for ddl in _SCHEMA_SQL:
                self._conn.execute(ddl)
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if int(self._conn.execute("SELECT COUNT(*) FROM membrane_revisions").fetchone()[0]) == 0:
                    self._conn.execute(
                        "INSERT INTO membrane_revisions VALUES (0, 0, 0, 'GENESIS', ?, ?, ?, 0)",
                        (_cjson(initial_scheduler or {}), _cjson(initial_profile or {}), _cjson(initial_drift or {})),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _row_to_snapshot(self, row: sqlite3.Row) -> RevisionSnapshot:
        return RevisionSnapshot(
            int(row["revision_id"]), int(row["parent_revision"]), int(row["source_revision"]),
            str(row["status"]), json.loads(str(row["scheduler_json"])),
            json.loads(str(row["profile_json"])), json.loads(str(row["drift_json"])), int(row["created_ts"]),
        )

    def _head_unlocked(self) -> int:
        row = self._conn.execute("SELECT COALESCE(MAX(revision_id), 0) AS rev FROM membrane_revisions").fetchone()
        return int(row["rev"]) if row is not None else 0

    def _insert_revision(
        self, rev_id: int, parent_rev: int, source_rev: int, status: str,
        sched_j: str, prof_j: str, drift_j: str, ts: int,
    ) -> None:
        self._conn.execute(
            "INSERT INTO membrane_revisions VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (rev_id, parent_rev, source_rev, status, sched_j, prof_j, drift_j, ts),
        )

    def active_revision(self) -> int:
        with self._lock:
            return self._head_unlocked()

    def get_revision(self, revision_id: int) -> RevisionSnapshot:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM membrane_revisions WHERE revision_id = ?", (revision_id,)
            ).fetchone()
            if row is None:
                raise RevisionNotFoundError(f"Membrane revision {revision_id} not found")
            return self._row_to_snapshot(row)

    def get_commit_summary(self, batch_key: str) -> dict[str, object] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT summary_json, status FROM permeate_commits WHERE batch_key = ?", (batch_key,)
            ).fetchone()
            return None if row is None else {"status": str(row["status"]), "summary": json.loads(str(row["summary_json"]))}

    # ------------------------------------------------------------------
    # Resumable ingest checkpoint sessions (transport-level, no ledger rev)
    # ------------------------------------------------------------------

    @staticmethod
    def _session_row_to_dict(row: sqlite3.Row) -> dict[str, object]:
        return {
            "session_id": str(row["session_id"]),
            "batch_key": str(row["batch_key"]),
            "cutoff_ts": int(row["cutoff_ts"]),
            "expected_revision": int(row["expected_revision"]),
            "cip_stage": int(row["cip_stage"]),
            "committed_ts": int(row["committed_ts"]),
            "combine_policy": str(row["combine_policy"]),
            "status": str(row["status"]),
            "created_ts": int(row["created_ts"]),
            "updated_ts": int(row["updated_ts"]),
            "chunk_count": int(row["chunk_count"]),
            "raw_frame_count": int(row["raw_frame_count"]),
            "pad_count": int(row["pad_count"]),
            "canonical_digest": None if row["canonical_digest"] is None else str(row["canonical_digest"]),
            "final_revision": None if row["final_revision"] is None else int(row["final_revision"]),
            "result_json": None if row["result_json"] is None else str(row["result_json"]),
        }

    def get_ingest_session(self, session_id: str) -> dict[str, object] | None:
        """Return a persisted resumable ingest session, or `None` after restart miss."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM ingest_sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            return None if row is None else self._session_row_to_dict(row)

    def create_ingest_session(
        self,
        *,
        session_id: str,
        batch_key: str,
        cutoff_ts: int,
        expected_revision: int,
        cip_stage: int = 0,
        committed_ts: int = 0,
        combine_policy: str = "auto",
        created_ts: int = 0,
    ) -> tuple[dict[str, object], bool]:
        """Create a checkpoint session idempotently; return `(session, created)`."""
        if not session_id or not str(session_id).strip():
            raise ValueError("session_id must be non-empty")
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM ingest_sessions WHERE session_id = ?", (session_id,)
                ).fetchone()
                if existing is not None:
                    old = self._session_row_to_dict(existing)
                    spec = {
                        "batch_key": batch_key,
                        "cutoff_ts": int(cutoff_ts),
                        "expected_revision": int(expected_revision),
                        "cip_stage": int(cip_stage),
                        "committed_ts": int(committed_ts),
                        "combine_policy": combine_policy,
                    }
                    for key, value in spec.items():
                        if old.get(key) != value:
                            raise IngestSessionConflict(
                                f"ingest session '{session_id}' reused with conflicting {key}: "
                                f"persisted={old.get(key)!r} request={value!r}"
                            )
                    self._conn.execute("COMMIT")
                    return old, False
                self._conn.execute(
                    "INSERT INTO ingest_sessions VALUES (?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, ?, 0, 0, 0, NULL, NULL, NULL)",
                    (
                        session_id, batch_key, int(cutoff_ts), int(expected_revision),
                        int(cip_stage), int(committed_ts), combine_policy,
                        int(created_ts), int(created_ts),
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        session = self.get_ingest_session(session_id)
        assert session is not None
        return session, True

    def put_ingest_chunk(
        self,
        *,
        session_id: str,
        chunk_id: str,
        chunk_index: int | None,
        frames_json: str,
        frame_count: int,
        pad_count: int,
        payload_digest: str,
        received_ts: int = 0,
    ) -> tuple[dict[str, object], dict[str, object], bool]:
        """Persist one chunk atomically and idempotently.

        Returns `(chunk_row, session_row, stored_new)`. Re-sending the same
        `(session_id, chunk_id)` with the same digest is a no-op replay.
        """
        if not chunk_id or not str(chunk_id).strip():
            raise ValueError("chunk_id must be non-empty")
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                session_row = self._conn.execute(
                    "SELECT * FROM ingest_sessions WHERE session_id = ?", (session_id,)
                ).fetchone()
                if session_row is None:
                    raise IngestSessionNotFound(f"ingest session '{session_id}' not found")
                session = self._session_row_to_dict(session_row)
                existing_chunk = self._conn.execute(
                    "SELECT * FROM ingest_chunks WHERE session_id = ? AND chunk_id = ?",
                    (session_id, chunk_id),
                ).fetchone()
                if existing_chunk is not None:
                    if str(existing_chunk["payload_digest"]) != payload_digest:
                        raise IngestSessionConflict(
                            f"chunk '{chunk_id}' of session '{session_id}' reused with different content"
                        )
                    self._conn.execute("COMMIT")
                    chunk = {
                        "session_id": session_id,
                        "chunk_id": chunk_id,
                        "chunk_index": None if existing_chunk["chunk_index"] is None else int(existing_chunk["chunk_index"]),
                        "frame_count": int(existing_chunk["frame_count"]),
                        "pad_count": int(existing_chunk["pad_count"]),
                        "payload_digest": str(existing_chunk["payload_digest"]),
                        "received_ts": int(existing_chunk["received_ts"]),
                        "frames_json": str(existing_chunk["frames_json"]),
                    }
                    return chunk, session, False
                if session["status"] in INGEST_SESSION_TERMINAL_STATUSES:
                    raise IngestSessionFinalized(
                        f"ingest session '{session_id}' is already finalized "
                        f"(status={session['status']}); re-send via batch replay"
                    )
                self._conn.execute(
                    "INSERT INTO ingest_chunks VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        session_id, chunk_id,
                        None if chunk_index is None else int(chunk_index),
                        int(frame_count), int(pad_count), payload_digest,
                        int(received_ts), frames_json,
                    ),
                )
                self._conn.execute(
                    "UPDATE ingest_sessions SET chunk_count = chunk_count + 1, "
                    "raw_frame_count = raw_frame_count + ?, pad_count = pad_count + ?, "
                    "updated_ts = ? WHERE session_id = ?",
                    (int(frame_count), int(pad_count), int(received_ts), session_id),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        updated = self.get_ingest_session(session_id)
        assert updated is not None
        return (
            {
                "session_id": session_id, "chunk_id": chunk_id,
                "chunk_index": chunk_index, "frame_count": int(frame_count),
                "pad_count": int(pad_count), "payload_digest": payload_digest,
                "received_ts": int(received_ts), "frames_json": frames_json,
            },
            updated,
            True,
        )

    def list_ingest_chunks(self, session_id: str) -> list[dict[str, object]]:
        """Return all persisted chunks in canonical reconstruction order."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM ingest_chunks WHERE session_id = ? "
                "ORDER BY CASE WHEN chunk_index IS NULL THEN 1 ELSE 0 END, chunk_index, rowid",
                (session_id,),
            ).fetchall()
            return [
                {
                    "chunk_id": str(r["chunk_id"]),
                    "chunk_index": None if r["chunk_index"] is None else int(r["chunk_index"]),
                    "frame_count": int(r["frame_count"]),
                    "pad_count": int(r["pad_count"]),
                    "payload_digest": str(r["payload_digest"]),
                    "received_ts": int(r["received_ts"]),
                    "frames_json": str(r["frames_json"]),
                }
                for r in rows
            ]

    def complete_ingest_session(
        self,
        session_id: str,
        *,
        status: str,
        canonical_digest: str | None,
        final_revision: int | None,
        result_json: str,
        updated_ts: int = 0,
    ) -> dict[str, object]:
        """Mark a session finalized (or empty) and persist its receipt for replay."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    "UPDATE ingest_sessions SET status = ?, canonical_digest = ?, "
                    "final_revision = ?, result_json = ?, updated_ts = ? WHERE session_id = ?",
                    (status, canonical_digest, final_revision, result_json, int(updated_ts), session_id),
                )
                if cur.rowcount == 0:
                    raise IngestSessionNotFound(f"ingest session '{session_id}' not found")
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        session = self.get_ingest_session(session_id)
        assert session is not None
        return session

    def list_ingest_sessions(self, status: str | None = None) -> list[dict[str, object]]:
        """List checkpoint sessions (used by recovery/inspection tooling)."""
        with self._lock:
            if status is None:
                rows = self._conn.execute(
                    "SELECT * FROM ingest_sessions ORDER BY created_ts, session_id"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM ingest_sessions WHERE status = ? ORDER BY created_ts, session_id",
                    (status,),
                ).fetchall()
            return [self._session_row_to_dict(r) for r in rows]

    def commit_batch(
        self, batch_key: str, expected_revision: int, payload_digest: str, sample_count: int,
        summary_state: dict[str, object], scheduler_state: dict[str, object],
        profile_state: dict[str, object], drift_state: dict[str, object], committed_ts: int,
    ) -> CommitReceipt:
        """Atomically commit a batch with optimistic revision and idempotency checks."""
        if not batch_key or not batch_key.strip():
            raise ValueError("batch_key must be non-empty")
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM permeate_commits WHERE batch_key = ?", (batch_key,)
                ).fetchone()
                if existing is not None:
                    if str(existing["payload_digest"]) != payload_digest:
                        raise IdempotencyConflictError(f"batch_key '{batch_key}' digest conflict")
                    self._conn.execute("COMMIT")
                    return CommitReceipt(
                        batch_key, int(existing["revision_id"]), payload_digest,
                        int(existing["sample_count"]), True, str(existing["status"]),
                    )
                cur_rev = self._head_unlocked()
                if cur_rev != expected_revision:
                    raise RevisionConflictError(f"Expected revision {expected_revision}, ledger head is {cur_rev}")
                next_rev = cur_rev + 1
                self._insert_revision(
                    next_rev, cur_rev, next_rev, "COMMITTED",
                    _cjson(scheduler_state), _cjson(profile_state), _cjson(drift_state), committed_ts,
                )
                self._conn.execute(
                    "INSERT INTO permeate_commits VALUES (?, ?, ?, ?, 'COMMITTED', ?, ?)",
                    (batch_key, next_rev, payload_digest, sample_count, _cjson(summary_state), committed_ts),
                )
                self._conn.execute("COMMIT")
                return CommitReceipt(batch_key, next_rev, payload_digest, sample_count, False, "COMMITTED")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def record_withdrawal(
        self, withdrawal_key: str, batch_key: str, housing_id: str, expected_revision: int,
        delta_state: dict[str, object], updated_summary_state: dict[str, object],
        scheduler_state: dict[str, object], profile_state: dict[str, object],
        drift_state: dict[str, object], withdrawn_ts: int,
    ) -> WithdrawalReceipt:
        """Atomically record a late housing withdrawal and advance revision fence."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM withdrawn_modules WHERE withdrawal_key = ?", (withdrawal_key,)
                ).fetchone()
                if existing is not None:
                    self._conn.execute("COMMIT")
                    return WithdrawalReceipt(
                        withdrawal_key, str(existing["batch_key"]),
                        str(existing["housing_id"]), int(existing["revision_id"]), True,
                    )
                if not self._conn.execute("SELECT 1 FROM permeate_commits WHERE batch_key = ?", (batch_key,)).fetchone():
                    raise KeyError(f"batch_key '{batch_key}' not found for withdrawal")
                cur_rev = self._head_unlocked()
                if cur_rev != expected_revision:
                    raise RevisionConflictError(f"Expected revision {expected_revision}, ledger head is {cur_rev}")
                next_rev = cur_rev + 1
                self._insert_revision(
                    next_rev, cur_rev, next_rev, "WITHDRAWAL",
                    _cjson(scheduler_state), _cjson(profile_state), _cjson(drift_state), withdrawn_ts,
                )
                self._conn.execute(
                    "UPDATE permeate_commits SET summary_json = ?, status = 'PARTIALLY_WITHDRAWN' WHERE batch_key = ?",
                    (_cjson(updated_summary_state), batch_key),
                )
                self._conn.execute(
                    "INSERT INTO withdrawn_modules VALUES (?, ?, ?, ?, ?, ?)",
                    (withdrawal_key, batch_key, housing_id, next_rev, _cjson(delta_state), withdrawn_ts),
                )
                self._conn.execute("COMMIT")
                return WithdrawalReceipt(withdrawal_key, batch_key, housing_id, next_rev, False)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def rollback_to_revision(
        self, target_revision: int, reason: str = "operator_rollback", rollback_ts: int = 0
    ) -> RollbackReceipt:
        """Roll back active state to `target_revision` under a monotonic fence revision."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                target = self._conn.execute(
                    "SELECT * FROM membrane_revisions WHERE revision_id = ?", (target_revision,)
                ).fetchone()
                if target is None:
                    raise RevisionNotFoundError(f"Target revision {target_revision} does not exist")
                from_rev = self._head_unlocked()
                cur = self._conn.execute(
                    "UPDATE permeate_commits SET status = 'ROLLED_BACK' WHERE revision_id > ? AND status != 'ROLLED_BACK'",
                    (target_revision,),
                )
                fence_rev = from_rev + 1
                self._insert_revision(
                    fence_rev, from_rev, target_revision, "ROLLED_BACK_FENCE",
                    str(target["scheduler_json"]), str(target["profile_json"]), str(target["drift_json"]), rollback_ts,
                )
                self._conn.execute("COMMIT")
                return RollbackReceipt(
                    from_rev, target_revision, fence_rev, int(cur.rowcount), reason, self._row_to_snapshot(target)
                )
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def stats(self) -> LedgerStats:
        """Return operational WAL statistics and revision/commit counts."""
        with self._lock:
            rev = self._conn.execute(
                "SELECT COUNT(*) AS cnt, COALESCE(MAX(revision_id), 0) AS head FROM membrane_revisions"
            ).fetchone()
            com = self._conn.execute(
                "SELECT SUM(CASE WHEN status IN ('COMMITTED','PARTIALLY_WITHDRAWN') THEN 1 ELSE 0 END) AS ok_cnt, "
                "SUM(CASE WHEN status='ROLLED_BACK' THEN 1 ELSE 0 END) AS rb_cnt FROM permeate_commits"
            ).fetchone()
            wd = self._conn.execute("SELECT COUNT(*) AS cnt FROM withdrawn_modules").fetchone()
            return LedgerStats(
                int(rev["head"]), self._journal_mode, int(rev["cnt"]),
                int(com["ok_cnt"] or 0), int(com["rb_cnt"] or 0), int(wd["cnt"]),
            )
