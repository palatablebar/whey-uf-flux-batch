"""Checkpoint-resumable ingestion coordinator: durable chunks, reassembly, scoped commit."""

from __future__ import annotations

import json
import threading
from typing import Any, Iterable

from whey_uf_flux_batch.membrane_wal_store.contracts import (
    IngestSessionNotFound,
)
from whey_uf_flux_batch.permeate_lot_slice.contracts import PermeateFrame
from whey_uf_flux_batch.permeate_lot_slice.service import (
    _compute_canonical_digest,
    canonical_sort_key,
    frame_from_mapping,
)

from .contracts import (
    POLICY_AUTO,
    SESSION_COMMITTED,
    SESSION_EMPTY,
    SESSION_OPEN,
    CombinePlan,
)
from .planner import CombineScopePlanner, CombineScopeThresholds

__all__ = ["ResumableIngestService"]


def _dumps(value: dict[str, object]) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


class ResumableIngestService:
    """Persist chunk checkpoints and finalize the canonical whole-lot estimate.

    Chunk uploads only touch the WAL checkpoint tables (never membrane
    revisions, gradient state, or ledger counters). Finalization reassembles
    every persisted chunk and delegates to the existing single-lot commit
    path, so the estimate is bit-identical to submitting the complete batch
    once -- regardless of chunk concurrency, arrival order, or restart.
    """

    def __init__(
        self,
        pipeline: Any,
        planner: CombineScopePlanner | None = None,
    ) -> None:
        self._pipeline = pipeline
        self._store = pipeline.store
        config = getattr(pipeline, "config", None)
        if planner is None and config is not None and hasattr(config, "combine_min_samples_per_skid"):
            thresholds = CombineScopeThresholds(
                min_samples_per_skid=int(config.combine_min_samples_per_skid),
                cip_window_seconds=int(config.combine_cip_window_seconds),
                feature_mean_sigma=float(config.combine_feature_sigma),
                target_mean_sigma=float(config.combine_target_sigma),
                variance_ratio_max=float(config.combine_variance_ratio_max),
            )
            planner = CombineScopePlanner(
                thresholds, min_variance_floor=float(config.min_variance_floor)
            )
        self._planner = planner or CombineScopePlanner()
        self._locks_guard = threading.Lock()
        self._session_locks: dict[str, threading.Lock] = {}

    @property
    def planner(self) -> CombineScopePlanner:
        return self._planner

    def _session_lock(self, session_id: str) -> threading.Lock:
        with self._locks_guard:
            lock = self._session_locks.get(session_id)
            if lock is None:
                lock = threading.Lock()
                self._session_locks[session_id] = lock
            return lock

    # ------------------------------------------------------------------
    # Session / chunk checkpoint operations
    # ------------------------------------------------------------------

    def start_session(
        self,
        *,
        session_id: str | None = None,
        batch_key: str | None = None,
        cutoff_ts: int,
        expected_revision: int | None = None,
        cip_stage: int = 0,
        committed_ts: int = 0,
        combine_policy: str = POLICY_AUTO,
        created_ts: int = 0,
    ) -> tuple[dict[str, object], bool]:
        """Create or idempotently re-open a checkpoint session."""
        sid = session_id or batch_key
        if not sid or not str(sid).strip():
            raise ValueError("session_id (or batch_key) must be non-empty")
        bkey = batch_key or sid
        if expected_revision is None:
            expected_revision = self._store.active_revision()
        return self._store.create_ingest_session(
            session_id=str(sid),
            batch_key=str(bkey),
            cutoff_ts=int(cutoff_ts),
            expected_revision=int(expected_revision),
            cip_stage=int(cip_stage),
            committed_ts=int(committed_ts),
            combine_policy=combine_policy,
            created_ts=int(created_ts),
        )

    def upload_chunk(
        self,
        session_id: str,
        frames: Iterable[PermeateFrame],
        *,
        chunk_id: str | None = None,
        chunk_index: int | None = None,
        total_chunks: int | None = None,
        received_ts: int = 0,
    ) -> dict[str, object]:
        """Persist one chunk; concurrent/out-of-order/replayed chunks are safe."""
        session = self._store.get_ingest_session(session_id)
        if session is None:
            raise IngestSessionNotFound(f"ingest session '{session_id}' not found")

        frame_tuple = tuple(frames)
        cutoff_ts = int(session["cutoff_ts"])
        ordered = tuple(sorted(frame_tuple, key=canonical_sort_key))
        digest = _compute_canonical_digest(ordered, cutoff_ts)
        if chunk_id is None:
            chunk_id = f"chunk-{int(chunk_index)}" if chunk_index is not None else f"auto-{digest[:20]}"

        frames_json = _dumps([frame.to_dict() for frame in frame_tuple])
        pad_count = sum(1 for frame in frame_tuple if frame.is_flush_pad)
        _chunk, updated, stored_new = self._store.put_ingest_chunk(
            session_id=session_id,
            chunk_id=str(chunk_id),
            chunk_index=None if chunk_index is None else int(chunk_index),
            frames_json=frames_json,
            frame_count=len(frame_tuple),
            pad_count=pad_count,
            payload_digest=digest,
            received_ts=int(received_ts),
        )

        chunks = self._store.list_ingest_chunks(session_id)
        indexes = sorted(
            {int(chunk["chunk_index"]) for chunk in chunks if chunk["chunk_index"] is not None}
        )
        coverage: dict[str, object] = {
            "stored_chunks": len(chunks),
            "chunk_indexes": indexes,
            "distinct_indexes": len(indexes),
        }
        if total_chunks is not None:
            total = int(total_chunks)
            expected_indexes = set(range(total))
            coverage["total_chunks"] = total
            coverage["missing_indexes"] = sorted(expected_indexes - set(indexes))
            coverage["all_indexes_received"] = expected_indexes.issubset(set(indexes))

        return {
            "mode": "chunk_accepted",
            "session_id": session_id,
            "batch_key": updated["batch_key"],
            "chunk_id": str(chunk_id),
            "chunk_index": None if chunk_index is None else int(chunk_index),
            "stored_new": stored_new,
            "replayed": not stored_new,
            "chunk_frames": len(frame_tuple),
            "chunk_flush_pads": pad_count,
            "chunk_digest": digest,
            "session_progress": {
                "status": updated["status"],
                "chunk_count": updated["chunk_count"],
                "raw_frame_count": updated["raw_frame_count"],
                "persisted_pad_rows": updated["pad_count"],
            },
            "coverage": coverage,
        }

    def get_status(self, session_id: str) -> dict[str, object]:
        """Return checkpoint progress and any already-finalized receipt."""
        session = self._store.get_ingest_session(session_id)
        if session is None:
            raise IngestSessionNotFound(f"ingest session '{session_id}' not found")
        chunks = self._store.list_ingest_chunks(session_id)
        result = session.get("result_json")
        return {
            "session_id": session_id,
            "status": session["status"],
            "batch_key": session["batch_key"],
            "combine_policy": session["combine_policy"],
            "cutoff_ts": session["cutoff_ts"],
            "expected_revision": session["expected_revision"],
            "chunk_count": session["chunk_count"],
            "raw_frame_count": session["raw_frame_count"],
            "persisted_pad_rows": session["pad_count"],
            "canonical_digest": session["canonical_digest"],
            "final_revision": session["final_revision"],
            "chunks": [
                {
                    "chunk_id": chunk["chunk_id"],
                    "chunk_index": chunk["chunk_index"],
                    "frame_count": chunk["frame_count"],
                    "pad_count": chunk["pad_count"],
                    "payload_digest": chunk["payload_digest"],
                }
                for chunk in chunks
            ],
            "receipt": json.loads(str(result)) if result else None,
        }

    def load_frames(self, session_id: str) -> tuple[PermeateFrame, ...]:
        """Reconstruct every persisted chunk into typed frames in chunk order."""
        frames: list[PermeateFrame] = []
        for chunk in self._store.list_ingest_chunks(session_id):
            raw_rows = json.loads(str(chunk["frames_json"]))
            for raw in raw_rows:
                frames.append(frame_from_mapping(raw))
        return tuple(frames)

    # ------------------------------------------------------------------
    # Finalization / scoped accounting
    # ------------------------------------------------------------------

    def finalize(
        self,
        session_id: str,
        *,
        combine_policy: str | None = None,
        finalize_ts: int = 0,
    ) -> dict[str, object]:
        """Reassemble checkpointed chunks, decide scope, and commit the estimate."""
        from contextlib import nullcontext

        state_lock = getattr(self._pipeline, "state_lock", None)
        with self._session_lock(session_id), (state_lock or nullcontext()):
            session = self._store.get_ingest_session(session_id)
            if session is None:
                raise IngestSessionNotFound(f"ingest session '{session_id}' not found")
            if session["status"] in (SESSION_COMMITTED, SESSION_EMPTY) and session.get("result_json"):
                return json.loads(str(session["result_json"]))

            policy = combine_policy or str(session["combine_policy"])
            frames = self.load_frames(session_id)
            cutoff_ts = int(session["cutoff_ts"])
            sliced = self._pipeline._slicer.slice_lot(frames, cutoff_ts=cutoff_ts)
            plan = self._planner.plan(sliced.frames, cutoff_ts=cutoff_ts, policy=policy)
            receipt = self._commit_scoped(session, sliced, plan)

            result = dict(receipt)
            result["session_id"] = session_id
            final_revision = result.get("revision_id")
            self._store.complete_ingest_session(
                session_id,
                status=str(receipt["session_status"]),
                canonical_digest=sliced.payload_digest,
                final_revision=int(final_revision) if isinstance(final_revision, int) else None,
                result_json=_dumps(result),
                updated_ts=int(finalize_ts),
            )
            return result

    def commit_scoped_lot(
        self,
        *,
        batch_key: str,
        raw_frames: Iterable[PermeateFrame],
        cutoff_ts: int,
        expected_revision: int,
        cip_stage: int = 0,
        committed_ts: int = 0,
        combine_policy: str = POLICY_AUTO,
    ) -> dict[str, object]:
        """Plan combine scope for a non-session commit request and account it."""
        frames = tuple(raw_frames)
        sliced = self._pipeline._slicer.slice_lot(frames, cutoff_ts=cutoff_ts)
        plan = self._planner.plan(sliced.frames, cutoff_ts=cutoff_ts, policy=combine_policy)
        session: dict[str, object] = {
            "session_id": None,
            "batch_key": batch_key,
            "cutoff_ts": int(cutoff_ts),
            "expected_revision": int(expected_revision),
            "cip_stage": int(cip_stage),
            "committed_ts": int(committed_ts),
            "status": SESSION_OPEN,
            "chunk_count": 1,
            "raw_frame_count": sliced.audit.total_received,
            "pad_count": sliced.audit.dropped_flush_pad,
        }
        return self._commit_scoped(session, sliced, plan)

    def handle_commit_envelope(
        self,
        *,
        batch_key: str | None,
        raw_frames: Iterable[PermeateFrame],
        cutoff_ts: int,
        expected_revision: int | None = None,
        cip_stage: int = 0,
        committed_ts: int = 0,
        session_id: str | None = None,
        chunk_id: str | None = None,
        chunk_index: int | None = None,
        total_chunks: int | None = None,
        finalize: bool = False,
        combine_policy: str | None = None,
        created_ts: int = 0,
        received_ts: int = 0,
    ) -> dict[str, object]:
        """Entry point used by the existing `/commit` interface and pipeline method."""
        sid = session_id or batch_key
        if not sid or not str(sid).strip():
            raise ValueError("A resume request requires session_id, resume_key, or batch_key")
        sid = str(sid)

        # A continuation/finalize request may omit the immutable session spec
        # (e.g. batch_key/cutoff); re-open with the persisted contract so
        # retries and alias spellings never trigger a spurious conflict.
        existing = self._store.get_ingest_session(sid)
        if existing is not None:
            # The session contract is immutable for re-open checks; a policy
            # override is applied later by finalize() rather than rewriting it.
            start_kwargs: dict[str, object] = {
                "session_id": sid,
                "batch_key": str(existing["batch_key"]),
                "cutoff_ts": int(existing["cutoff_ts"]),
                "expected_revision": int(existing["expected_revision"]),
                "cip_stage": int(existing["cip_stage"]),
                "committed_ts": int(existing["committed_ts"]),
                "combine_policy": str(existing["combine_policy"]),
                "created_ts": int(existing["created_ts"]),
            }
            effective_cutoff = int(existing["cutoff_ts"])
        else:
            start_kwargs = {
                "session_id": sid,
                "batch_key": batch_key or sid,
                "cutoff_ts": int(cutoff_ts),
                "expected_revision": expected_revision,
                "cip_stage": int(cip_stage),
                "committed_ts": int(committed_ts),
                "combine_policy": combine_policy or POLICY_AUTO,
                "created_ts": int(created_ts),
            }
            effective_cutoff = int(cutoff_ts)
        session, _created = self.start_session(**start_kwargs)  # type: ignore[arg-type]

        frame_tuple = tuple(raw_frames)
        ack: dict[str, object] | None = None
        if frame_tuple:
            ack = self.upload_chunk(
                sid,
                frame_tuple,
                chunk_id=chunk_id,
                chunk_index=chunk_index,
                total_chunks=total_chunks,
                received_ts=received_ts,
            )

        if finalize:
            return self.finalize(sid, combine_policy=combine_policy, finalize_ts=received_ts)

        if ack is not None:
            return ack
        return {
            "mode": "session_ready",
            "session_id": sid,
            "batch_key": session["batch_key"],
            "status": session["status"],
            "cutoff_ts": effective_cutoff,
            "session_progress": {
                "chunk_count": session["chunk_count"],
                "raw_frame_count": session["raw_frame_count"],
                "persisted_pad_rows": session["pad_count"],
            },
            "combine_policy": session["combine_policy"],
        }

    # ------------------------------------------------------------------
    # Internal accounting
    # ------------------------------------------------------------------

    def _base_receipt(
        self,
        session: dict[str, object],
        sliced: Any,
        plan: CombinePlan,
        *,
        mode: str,
    ) -> dict[str, object]:
        audit = sliced.audit
        return {
            "mode": mode,
            "session_id": session.get("session_id"),
            "batch_key": session["batch_key"],
            "cutoff_ts": int(session["cutoff_ts"]),
            "combine": plan.to_dict(),
            "combine_scope": plan.scope,
            "combine_decision": plan.decision,
            "combine_basis": list(plan.basis_messages),
            "checkpoint": {
                "durable_store": "sqlite_wal",
                "chunk_count": int(session.get("chunk_count", 0) or 0),
                "raw_frame_count": int(session.get("raw_frame_count", audit.total_received) or 0),
                "persisted_pad_rows": int(session.get("pad_count", audit.dropped_flush_pad) or 0),
                "restart_safe": True,
            },
            "total_received": audit.total_received,
            "accepted_samples": audit.accepted,
            "dropped_future_cip": audit.dropped_future_cip,
            "dropped_flush_pad": audit.dropped_flush_pad,
            "dropped_nonfinite": audit.dropped_nonfinite,
            "dropped_invalid_meta": audit.dropped_invalid_meta,
            "dropped_duplicate": audit.dropped_duplicate,
        }

    def _commit_scoped(
        self,
        session: dict[str, object],
        sliced: Any,
        plan: CombinePlan,
    ) -> dict[str, object]:
        base = self._base_receipt(
            session, sliced, plan, mode="resume_finalized" if session.get("session_id") else "scoped_commit"
        )

        if plan.scope == "empty" or sliced.audit.accepted == 0:
            head_rev = self._pipeline.active_revision
            return {
                **base,
                "session_status": SESSION_EMPTY,
                "committed": False,
                "replayed": False,
                "status": "NO_ACCEPTED_FRAMES",
                "revision_id": head_rev,
                "reduction_digest": None,
                "commits": [],
                "message": (
                    "Checkpointed rows are flush placeholders or excluded telemetry; "
                    "formal membrane accounting and ledger counters are unchanged."
                ),
            }

        cutoff_ts = int(session["cutoff_ts"])
        expected_revision = int(session["expected_revision"])
        cip_stage = int(session.get("cip_stage", 0) or 0)
        committed_ts = int(session.get("committed_ts", 0) or 0)

        if plan.scope in ("combined", "single"):
            commit_result = self._pipeline.commit_lot(
                batch_key=str(session["batch_key"]),
                raw_frames=sliced.frames,
                cutoff_ts=cutoff_ts,
                expected_revision=expected_revision,
                cip_stage=cip_stage,
                committed_ts=committed_ts,
            )
            return {
                **commit_result,
                **base,
                "session_status": SESSION_COMMITTED,
                "committed": True,
                "commits": [commit_result],
            }

        # System decided SEPARATE: one formal lot per skid, chained revisions.
        receipts: list[dict[str, object]] = []
        current_expected = expected_revision
        for report in plan.skid_reports:
            skid = report.skid_bank
            skid_frames = tuple(frame for frame in sliced.frames if frame.skid_bank == skid)
            sub_batch_key = f"{session['batch_key']}::skid={skid}"
            commit_result = self._pipeline.commit_lot(
                batch_key=sub_batch_key,
                raw_frames=skid_frames,
                cutoff_ts=cutoff_ts,
                expected_revision=current_expected,
                cip_stage=cip_stage,
                committed_ts=committed_ts,
            )
            receipts.append({"skid_bank": skid, **commit_result})
            current_expected = int(commit_result["revision_id"])

        quarantined = sorted(
            {
                housing
                for receipt in receipts
                for housing in receipt.get("quarantined_housings", [])  # type: ignore[union-attr]
            }
        )
        return {
            **base,
            "session_status": SESSION_COMMITTED,
            "committed": True,
            "status": "COMMITTED_SEPARATE",
            "revision_id": current_expected,
            "replayed": all(bool(receipt.get("replayed")) for receipt in receipts),
            "reduction_digest": None,
            "active_weights": None,
            "polyak_weights": None,
            "drift_alert": any(bool(receipt.get("drift_alert")) for receipt in receipts),
            "quarantined_housings": quarantined,
            "commits": receipts,
        }
