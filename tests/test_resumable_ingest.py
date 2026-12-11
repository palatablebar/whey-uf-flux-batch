"""Acceptance tests for checkpoint resume, concurrent out-of-order parity,
flush-placeholder isolation, system-decided combine scope, and budget."""

from __future__ import annotations

import json
import random
import tempfile
import threading
import time
import tracemalloc
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.request import Request, urlopen

from whey_uf_flux_batch.cli import run_cli
from whey_uf_flux_batch.flux_parity_audit.service import generate_synthetic_uf_lot
from whey_uf_flux_batch.http_api import MembraneApiDispatcher, create_http_server
from whey_uf_flux_batch.membrane_wal_store.contracts import IngestSessionFinalized
from whey_uf_flux_batch.pipeline import PipelineConfig, WheyUfFluxPipeline
from whey_uf_flux_batch.resumable_ingest import (
    CombineScopePlanner,
    ResumableIngestService,
    extract_resume_envelope,
)
from whey_uf_flux_batch.resumable_ingest.planner import CombineScopeThresholds
from whey_uf_flux_batch.permeate_lot_slice.contracts import PermeateFrame


def _regime_lot(
    skid_bank: str,
    count: int,
    seed: int,
    *,
    solids_range: tuple[float, float],
    decay_bias: float,
    base_ts: int = 1_700_000_000,
) -> tuple[PermeateFrame, ...]:
    rng = random.Random(seed)
    frames: list[PermeateFrame] = []
    for idx in range(count):
        tmp = round(2.6 + rng.uniform(0.0, 0.6), 4)
        velocity = round(0.6 + rng.uniform(0.0, 0.2), 4)
        solids = round(rng.uniform(*solids_range), 4)
        temp = round(20.0 + rng.uniform(0.0, 6.0), 4)
        decay = round(
            0.30 * tmp - 0.50 * velocity + 0.08 * solids + 0.015 * temp + decay_bias
            + rng.uniform(-0.02, 0.02),
            5,
        )
        frames.append(
            PermeateFrame(
                skid_bank=skid_bank,
                housing_id=f"{skid_bank}-H{idx % 3 + 1:02d}",
                tick_id=idx,
                cip_cycle_ts=base_ts + idx * 10,
                tmp_bar=tmp,
                crossflow_ms=velocity,
                protein_solids_pct=solids,
                feed_temp_c=temp,
                flux_decay_lmh=decay,
                is_flush_pad=False,
                housing_weight=round(0.9 + 0.05 * (idx % 3), 2),
            )
        )
    return tuple(frames)


def _chunks(frames: tuple[PermeateFrame, ...], size: int) -> list[tuple[PermeateFrame, ...]]:
    return [frames[i : i + size] for i in range(0, len(frames), size)]


def _concurrent_uploads(
    service: ResumableIngestService,
    session_id: str,
    chunks: list[tuple[PermeateFrame, ...]],
    *,
    indexed: bool = True,
    seed: int = 7,
) -> None:
    order = list(range(len(chunks)))
    random.Random(seed).shuffle(order)
    barrier = threading.Barrier(len(chunks))

    def _send(position: int) -> dict[str, object]:
        index = order[position]
        barrier.wait()
        kwargs: dict[str, object] = {"chunk_id": f"chunk-{index:02d}"}
        if indexed:
            kwargs["chunk_index"] = index
            kwargs["total_chunks"] = len(chunks)
        return service.upload_chunk(session_id, chunks[index], **kwargs)  # type: ignore[arg-type]

    with ThreadPoolExecutor(max_workers=max(2, len(chunks))) as pool:
        list(pool.map(_send, range(len(chunks))))


class TestCombineScopePlanner(unittest.TestCase):
    def test_compatible_two_skids_decide_combined_with_basis(self) -> None:
        lot = generate_synthetic_uf_lot(count=40, seed=4242)
        cutoff = max(f.cip_cycle_ts for f in lot)
        plan = CombineScopePlanner().plan(lot, cutoff, policy="auto")
        self.assertEqual(plan.scope, "combined")
        self.assertEqual(plan.decision, "COMBINED")
        self.assertEqual(set(plan.member_skids), {"SKID-A", "SKID-B"})
        codes = {check.code for check in plan.basis}
        self.assertIn("sample_coverage", codes)
        self.assertIn("cip_cycle_window", codes)
        self.assertIn("feature_regime_distance", codes)
        self.assertTrue(all(check.passed for check in plan.basis))
        serialized = json.dumps(plan.to_dict(), ensure_ascii=False)
        self.assertIn("combine-scope-v1", serialized)

    def test_divergent_concentrate_and_dilute_decide_separate(self) -> None:
        conc = _regime_lot("SKID-CONC", 12, 1, solids_range=(18.0, 26.0), decay_bias=0.35)
        dil = _regime_lot("SKID-DIL", 12, 2, solids_range=(5.0, 9.0), decay_bias=-0.25)
        cutoff = max(f.cip_cycle_ts for f in conc + dil)
        plan = CombineScopePlanner(CombineScopeThresholds()).plan(conc + dil, cutoff)
        self.assertEqual(plan.scope, "separate")
        self.assertEqual(plan.decision, "SEPARATE")
        failed = {check.code for check in plan.basis if not check.passed}
        self.assertIn("feature_regime_distance", failed)
        self.assertIn("target_regime_distance", failed)
        self.assertTrue(plan.rationale)
        # Receipt evidence is JSON-serializable.
        json.dumps(plan.to_dict(), ensure_ascii=False)

    def test_single_skid_and_empty_and_forced_policies(self) -> None:
        lot = generate_synthetic_uf_lot(count=12, seed=5)
        one_skid = tuple(f for f in lot if f.skid_bank == "SKID-A")
        cutoff = max(f.cip_cycle_ts for f in lot)
        plan_single = CombineScopePlanner().plan(one_skid, cutoff)
        self.assertEqual(plan_single.scope, "single")
        self.assertEqual(plan_single.decision, "SINGLE_SKID")

        plan_empty = CombineScopePlanner().plan((), cutoff)
        self.assertEqual(plan_empty.scope, "empty")
        self.assertEqual(plan_empty.decision, "EMPTY_PLACEHOLDER")

        conc = _regime_lot("SKID-CONC", 8, 3, solids_range=(18.0, 26.0), decay_bias=0.3)
        dil = _regime_lot("SKID-DIL", 8, 4, solids_range=(5.0, 9.0), decay_bias=-0.2)
        forced = CombineScopePlanner().plan(conc + dil, cutoff, policy="combined")
        self.assertEqual(forced.scope, "combined")
        self.assertEqual(forced.decision, "FORCE_COMBINED")
        forced_split = CombineScopePlanner().plan(conc + dil, cutoff, policy="separate")
        self.assertEqual(forced_split.scope, "separate")
        self.assertEqual(forced_split.decision, "FORCE_SEPARATE")

    def test_envelope_alias_normalization(self) -> None:
        env = extract_resume_envelope(
            {"resume_key": "s-9", "part_index": 2, "total_parts": 5, "final": True}
        )
        self.assertIsNotNone(env)
        assert env is not None
        self.assertTrue(env.is_resume)
        self.assertEqual(env.session_id, "s-9")
        self.assertEqual(env.chunk_index, 2)
        self.assertEqual(env.total_chunks, 5)
        self.assertTrue(env.finalize)
        self.assertIsNone(extract_resume_envelope({"batch_key": "plain", "frames": []}))


class TestResumableCheckpointParity(unittest.TestCase):
    def test_concurrent_shuffled_chunks_survive_restart_and_match_full_batch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "resume.sqlite3"
            lot = generate_synthetic_uf_lot(count=48, seed=31337)
            cutoff = max(f.cip_cycle_ts for f in lot)
            chunks = _chunks(lot, 6)

            pipe1 = WheyUfFluxPipeline(PipelineConfig(db_path=str(db_path)))
            svc1 = ResumableIngestService(pipe1)
            svc1.start_session(
                session_id="sess-restart",
                batch_key="bk-restart",
                cutoff_ts=cutoff,
                expected_revision=0,
                combine_policy="auto",
            )
            _concurrent_uploads(svc1, "sess-restart", chunks)
            before_crash = svc1.get_status("sess-restart")
            # Chunk checkpoints are not formal accounting.
            self.assertEqual(pipe1.active_revision, 0)
            self.assertEqual(pipe1.state_snapshot()["ledger"]["committed_batches"], 0)
            pipe1.close()

            # Simulate service restart: brand-new pipeline + coordinator on same WAL file.
            pipe2 = WheyUfFluxPipeline(PipelineConfig(db_path=str(db_path)))
            try:
                svc2 = ResumableIngestService(pipe2)
                recovered = svc2.get_status("sess-restart")
                self.assertEqual(recovered["chunk_count"], len(chunks))
                self.assertEqual(recovered["raw_frame_count"], len(lot))
                receipt = svc2.finalize("sess-restart")
                self.assertEqual(receipt["session_status"], "COMMITTED")
                self.assertEqual(receipt["accepted_samples"], len(lot))
                self.assertEqual(receipt["combine_scope"], "combined")
                self.assertEqual(len(receipt["combine_basis"]), len(receipt["combine"]["basis"]))

                reference = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
                try:
                    ref = reference.commit_lot(
                        "bk-full-reference", lot, cutoff, expected_revision=0
                    )
                finally:
                    reference.close()

                self.assertEqual(receipt["reduction_digest"], ref["reduction_digest"])
                self.assertEqual(list(receipt["active_weights"]), list(ref["active_weights"]))
                self.assertEqual(list(receipt["polyak_weights"]), list(ref["polyak_weights"]))
                self.assertEqual(receipt["revision_id"], 1)
                self.assertEqual(pipe2.active_revision, 1)
                self.assertEqual(pipe2.state_snapshot()["ledger"]["committed_batches"], 1)

                # Finalize is idempotent after restart-like replay.
                again = svc2.finalize("sess-restart")
                self.assertEqual(again["reduction_digest"], receipt["reduction_digest"])
                self.assertEqual(pipe2.active_revision, 1)
            finally:
                pipe2.close()

            self.assertEqual(before_crash["raw_frame_count"], len(lot))

    def test_single_skid_unindexed_out_of_order_frames_match_whole_batch(self) -> None:
        lot = tuple(
            PermeateFrame(
                skid_bank="SKID-CONC",
                housing_id=f"H-{i % 4 + 1:02d}",
                tick_id=i,
                cip_cycle_ts=1_700_000_000 + i * 10,
                tmp_bar=2.4 + 0.01 * (i % 5),
                crossflow_ms=0.7,
                protein_solids_pct=20.0 + 0.05 * i,
                feed_temp_c=24.0,
                flux_decay_lmh=1.2 + 0.001 * i,
                housing_weight=1.0,
            )
            for i in range(40)
        )
        cutoff = max(f.cip_cycle_ts for f in lot)
        chunks = _chunks(lot, 4)
        with tempfile.TemporaryDirectory() as tmp:
            pipe = WheyUfFluxPipeline(PipelineConfig(db_path=str(Path(tmp) / "s.sqlite3")))
            svc = ResumableIngestService(pipe)
            svc.start_session(session_id="same-skid", batch_key="same-skid-lot", cutoff_ts=cutoff)
            _concurrent_uploads(svc, "same-skid", chunks, indexed=False, seed=99)
            receipt = svc.finalize("same-skid")
            ref_pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
            try:
                ref = ref_pipe.commit_lot("same-skid-ref", lot, cutoff, expected_revision=0)
            finally:
                ref_pipe.close()
            self.assertEqual(receipt["combine_scope"], "single")
            self.assertEqual(receipt["reduction_digest"], ref["reduction_digest"])
            self.assertEqual(list(receipt["active_weights"]), list(ref["active_weights"]))
            pipe.close()

    def test_concurrent_finalize_is_single_commit(self) -> None:
        lot = generate_synthetic_uf_lot(count=24, seed=808)
        cutoff = max(f.cip_cycle_ts for f in lot)
        pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        try:
            svc = ResumableIngestService(pipe)
            svc.start_session(session_id="race-finalize", batch_key="race-lot", cutoff_ts=cutoff)
            _concurrent_uploads(svc, "race-finalize", _chunks(lot, 6))
            barrier = threading.Barrier(2)
            outcomes: list[dict[str, object]] = []

            def _finalize() -> None:
                barrier.wait()
                outcomes.append(svc.finalize("race-finalize"))

            threads = [threading.Thread(target=_finalize) for _ in range(2)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertEqual(len(outcomes), 2)
            self.assertEqual(outcomes[0]["reduction_digest"], outcomes[1]["reduction_digest"])
            self.assertEqual(pipe.active_revision, 1)
            self.assertEqual(pipe.state_snapshot()["ledger"]["committed_batches"], 1)
        finally:
            pipe.close()

    def test_flush_placeholder_resends_never_mutate_ledger(self) -> None:
        pad = PermeateFrame(
            skid_bank="SKID-DIL", housing_id="FLUSH", tick_id=900_001,
            cip_cycle_ts=1_700_000_100, tmp_bar=float("nan"), crossflow_ms=9.0,
            protein_solids_pct=-1.0, feed_temp_c=float("inf"), flux_decay_lmh=0.0,
            is_flush_pad=True, housing_weight=0.0,
        )
        valid = generate_synthetic_uf_lot(count=12, seed=606)
        cutoff = max(f.cip_cycle_ts for f in valid)
        pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        try:
            # Direct existing interface: pad-only submission is a no-op receipt.
            noop = pipe.commit_lot("pad-direct", [pad, pad], cutoff, expected_revision=0)
            self.assertEqual(noop["status"], "NO_ACCEPTED_FRAMES")
            self.assertFalse(noop["committed"])
            self.assertEqual(noop["revision_id"], 0)
            self.assertEqual(pipe.active_revision, 0)
            self.assertEqual(pipe.state_snapshot()["ledger"]["committed_batches"], 0)

            svc = ResumableIngestService(pipe)
            svc.start_session(session_id="pad-session", batch_key="pad-session-lot", cutoff_ts=cutoff)
            ack1 = svc.upload_chunk("pad-session", [pad], chunk_id="pad-a", chunk_index=0)
            ack2 = svc.upload_chunk("pad-session", [pad], chunk_id="pad-a", chunk_index=0)
            ack3 = svc.upload_chunk("pad-session", [pad], chunk_id="pad-b", chunk_index=1)
            self.assertTrue(ack1["stored_new"])
            self.assertTrue(ack2["replayed"])
            self.assertTrue(ack3["stored_new"])
            # The identical re-sent chunk is collapsed by chunk idempotency:
            # only two distinct pad rows are checkpointed.
            status_pad = svc.get_status("pad-session")
            self.assertEqual(status_pad["persisted_pad_rows"], 2)
            receipt = svc.finalize("pad-session")
            self.assertEqual(receipt["session_status"], "EMPTY")
            self.assertEqual(receipt["dropped_flush_pad"], 2)
            self.assertEqual(receipt["revision_id"], 0)
            self.assertEqual(pipe.state_snapshot()["ledger"]["committed_batches"], 0)
            self.assertEqual(pipe.active_revision, 0)

            # Mixed real frames + re-sent pads: estimate equals pad-free whole batch.
            svc2 = ResumableIngestService(pipe)
            svc2.start_session(session_id="mixed-session", batch_key="mixed-lot", cutoff_ts=cutoff)
            svc2.upload_chunk("mixed-session", valid[:6] + (pad,), chunk_id="m0", chunk_index=0)
            svc2.upload_chunk("mixed-session", valid[6:] + (pad, pad), chunk_id="m1", chunk_index=1)
            mixed = svc2.finalize("mixed-session")
            self.assertEqual(mixed["accepted_samples"], len(valid))
            self.assertEqual(mixed["dropped_flush_pad"], 3)
            self.assertEqual(mixed["revision_id"], 1)
            self.assertEqual(pipe.active_revision, 1)
        finally:
            pipe.close()

    def test_mixed_pad_digest_matches_isolated_whole_batch(self) -> None:
        pad = PermeateFrame(
            skid_bank="SKID-A", housing_id="FLUSH", tick_id=900_002,
            cip_cycle_ts=1_700_000_000, tmp_bar=3.0, crossflow_ms=0.8,
            protein_solids_pct=10.0, feed_temp_c=20.0, flux_decay_lmh=0.1,
            is_flush_pad=True,
        )
        valid = generate_synthetic_uf_lot(count=16, seed=707)
        cutoff = max(f.cip_cycle_ts for f in valid)
        pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        ref_pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        try:
            svc = ResumableIngestService(pipe)
            svc.start_session(session_id="mx", batch_key="mx-lot", cutoff_ts=cutoff)
            svc.upload_chunk("mx", tuple(valid) + (pad, pad), chunk_id="all", chunk_index=0)
            receipt = svc.finalize("mx")
            ref = ref_pipe.commit_lot("ref", valid, cutoff, expected_revision=0)
            self.assertEqual(receipt["reduction_digest"], ref["reduction_digest"])
            self.assertEqual(receipt["active_weights"], ref["active_weights"])
        finally:
            pipe.close()
            ref_pipe.close()

    def test_separate_scope_commits_per_skid_with_chain(self) -> None:
        conc = _regime_lot("SKID-CONC", 10, 11, solids_range=(18.0, 26.0), decay_bias=0.3)
        dil = _regime_lot("SKID-DIL", 10, 12, solids_range=(5.0, 9.0), decay_bias=-0.2)
        cutoff = max(f.cip_cycle_ts for f in conc + dil)
        pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        ref = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        try:
            svc = ResumableIngestService(pipe)
            svc.start_session(session_id="split", batch_key="split-lot", cutoff_ts=cutoff)
            _concurrent_uploads(svc, "split", _chunks(conc + dil, 5))
            receipt = svc.finalize("split")
            self.assertEqual(receipt["combine_scope"], "separate")
            self.assertEqual(len(receipt["commits"]), 2)
            by_skid = {item["skid_bank"]: item for item in receipt["commits"]}

            r_conc = ref.commit_lot("ref-conc", conc, cutoff, expected_revision=0)
            r_dil = ref.commit_lot(
                "ref-dil", dil, cutoff, expected_revision=r_conc["revision_id"]
            )
            self.assertEqual(
                by_skid["SKID-CONC"]["reduction_digest"], r_conc["reduction_digest"]
            )
            self.assertEqual(
                by_skid["SKID-DIL"]["reduction_digest"], r_dil["reduction_digest"]
            )
            self.assertEqual(
                list(receipt["commits"][-1]["polyak_weights"]),
                list(ref.state_snapshot()["scheduler"]["polyak_weights"]),
            )
            self.assertEqual(pipe.active_revision, 2)
            # Sub-batch keys are distinct formal ledger rows.
            stats = pipe.state_snapshot()["ledger"]
            self.assertEqual(stats["committed_batches"], 2)
        finally:
            pipe.close()
            ref.close()

    def test_pipeline_alias_methods_and_manager_aliases(self) -> None:
        from whey_uf_flux_batch.checkpoint import CheckpointManager
        from whey_uf_flux_batch.resume import ResumeManager

        self.assertIs(ResumeManager, ResumableIngestService)
        self.assertIs(CheckpointManager, ResumableIngestService)
        lot = generate_synthetic_uf_lot(count=10, seed=1212)
        cutoff = max(f.cip_cycle_ts for f in lot)
        pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        ref_pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        try:
            ack = pipe.resume_commit(
                session_id="alias-s", cutoff_ts=cutoff, batch_key="alias-bk",
                frames=lot[:5], chunk_index=0, total_chunks=2,
            )
            self.assertEqual(ack["mode"], "chunk_accepted")
            ack2 = pipe.upload_resume_chunk("alias-s", lot[5:], chunk_index=1, total_chunks=2)
            self.assertEqual(ack2["mode"], "chunk_accepted")
            receipt = pipe.commit_resume(session_id="alias-s", cutoff_ts=cutoff, finalize=True)
            ref = ref_pipe.commit_lot("alias-bk-ref", lot, cutoff, expected_revision=0)
            self.assertEqual(receipt["reduction_digest"], ref["reduction_digest"])
        finally:
            pipe.close()
            ref_pipe.close()

    def test_finalize_policy_override_through_commit_envelope(self) -> None:
        conc = _regime_lot("SKID-CONC", 8, 21, solids_range=(18.0, 26.0), decay_bias=0.3)
        dil = _regime_lot("SKID-DIL", 8, 22, solids_range=(5.0, 9.0), decay_bias=-0.2)
        cutoff = max(f.cip_cycle_ts for f in conc + dil)
        pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        try:
            svc = ResumableIngestService(pipe)
            svc.start_session(
                session_id="override", batch_key="override-bk",
                cutoff_ts=cutoff, combine_policy="auto",
            )
            svc.upload_chunk("override", conc + dil, chunk_id="all", chunk_index=0)
            # The /commit finalize envelope may carry a policy override.
            receipt = svc.handle_commit_envelope(
                batch_key="override-bk",
                raw_frames=(),
                cutoff_ts=cutoff,
                session_id="override",
                finalize=True,
                combine_policy="combined",
            )
            self.assertEqual(receipt["combine_scope"], "combined")
            self.assertEqual(receipt["combine_decision"], "FORCE_COMBINED")
            self.assertEqual(len(receipt["commits"]), 1)
            self.assertEqual(pipe.active_revision, 1)
        finally:
            pipe.close()

    def test_chunk_after_finalize_new_id_rejected_but_replay_allowed(self) -> None:
        lot = generate_synthetic_uf_lot(count=8, seed=3)
        cutoff = max(f.cip_cycle_ts for f in lot)
        pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        try:
            svc = ResumableIngestService(pipe)
            svc.start_session(session_id="fin", batch_key="fin-lot", cutoff_ts=cutoff)
            ack = svc.upload_chunk("fin", lot, chunk_id="c0", chunk_index=0)
            self.assertTrue(ack["stored_new"])
            receipt = svc.finalize("fin")
            self.assertEqual(receipt["session_status"], "COMMITTED")
            replay = svc.upload_chunk("fin", lot, chunk_id="c0", chunk_index=0)
            self.assertTrue(replay["replayed"])
            with self.assertRaises(IngestSessionFinalized):
                svc.upload_chunk("fin", lot, chunk_id="c-new")
        finally:
            pipe.close()

    def test_large_batch_time_and_memory_stay_within_budget(self) -> None:
        n_items = 2000
        lot = generate_synthetic_uf_lot(count=n_items, seed=9001)
        cutoff = max(f.cip_cycle_ts for f in lot)
        chunks = _chunks(lot, 125)  # 16 frames per chunk
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "large.sqlite3"
            pipe = WheyUfFluxPipeline(PipelineConfig(db_path=str(db_path)))
            try:
                svc = ResumableIngestService(pipe)
                svc.start_session(session_id="large", batch_key="large-lot", cutoff_ts=cutoff)
                tracemalloc.start()
                try:
                    t0 = time.perf_counter()
                    _concurrent_uploads(svc, "large", chunks, seed=123)
                    receipt = svc.finalize("large")
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    _current, peak_bytes = tracemalloc.get_traced_memory()
                finally:
                    tracemalloc.stop()
                self.assertEqual(receipt["accepted_samples"], n_items)
                self.assertEqual(receipt["combine_scope"], "combined")
                self.assertLess(elapsed_ms, 15_000.0)
                self.assertLess(peak_bytes / 1024.0, 256 * 1024)  # 256 MiB Python heap peak
            finally:
                pipe.close()

    def test_cli_resume_replay_and_bench_budget(self) -> None:
        code, payload = run_cli(["resume-replay", "--items", "24"])
        self.assertEqual(code, 0, payload)
        self.assertTrue(payload["passed"])
        self.assertTrue(all(payload["checks"].values()))

        bench_code, bench = run_cli(["bench", "--items", "240", "--batches", "8"])
        self.assertEqual(bench_code, 0)
        self.assertLess(bench["memory_growth_ratio"], 4.0)
        self.assertGreater(bench["throughput_items_per_sec"], 0.0)


class TestHttpResumeApi(unittest.TestCase):
    def _dispatcher(self, db_path: str = ":memory:") -> tuple[MembraneApiDispatcher, WheyUfFluxPipeline]:
        pipe = WheyUfFluxPipeline(PipelineConfig(db_path=db_path))
        return MembraneApiDispatcher(pipe), pipe

    def test_commit_endpoint_resume_alias_then_restart_finalize(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "http-resume.sqlite3")
            d1, pipe1 = self._dispatcher(db_path)
            lot = generate_synthetic_uf_lot(count=32, seed=5150)
            cutoff = max(f.cip_cycle_ts for f in lot)
            chunks = _chunks(lot, 8)
            sid = "http-sess-1"
            for index, chunk in enumerate(chunks):
                body = json.dumps(
                    {
                        "batch_key": "http-resume-bk",
                        "cutoff_ts": cutoff,
                        "expected_revision": 0,
                        "resume_key": sid,
                        "part_index": index,
                        "total_parts": len(chunks),
                        "frames": [f.to_dict() for f in chunk],
                    }
                ).encode("utf-8")
                status, payload = d1.dispatch("POST", "/api/v1/membranes/commit", body)
                self.assertEqual(status, 200, payload)
                self.assertEqual(payload["mode"], "chunk_accepted")
                self.assertEqual(payload["session_id"], sid)
            pipe1.close()

            pipe2 = WheyUfFluxPipeline(PipelineConfig(db_path=db_path))
            d2 = MembraneApiDispatcher(pipe2)
            try:
                status_get, status_payload = d2.dispatch(
                    "GET", f"/api/v1/membranes/ingest/sessions/{sid}"
                )
                self.assertEqual(status_get, 200)
                self.assertEqual(status_payload["chunk_count"], len(chunks))

                final_body = json.dumps({"session_id": sid}).encode("utf-8")
                status, receipt = d2.dispatch(
                    "POST", "/api/v1/membranes/ingest/finalize", final_body
                )
                self.assertEqual(status, 200, receipt)
                self.assertEqual(receipt["session_status"], "COMMITTED")
                self.assertEqual(receipt["accepted_samples"], len(lot))

                ref_pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
                try:
                    ref = ref_pipe.commit_lot("ref", lot, cutoff, expected_revision=0)
                finally:
                    ref_pipe.close()
                self.assertEqual(receipt["reduction_digest"], ref["reduction_digest"])
                self.assertEqual(receipt["combine_decision"], "COMBINED")
                self.assertTrue(receipt["combine_basis"])
            finally:
                pipe2.close()

    def test_real_http_server_concurrent_out_of_order_chunks(self) -> None:
        pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        server = create_http_server("127.0.0.1", 0, pipe)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()
        try:
            lot = generate_synthetic_uf_lot(count=36, seed=909)
            cutoff = max(f.cip_cycle_ts for f in lot)
            chunks = _chunks(lot, 6)
            order = list(range(len(chunks)))
            random.Random(11).shuffle(order)
            barrier = threading.Barrier(len(chunks))

            def post_chunk(position: int) -> None:
                index = order[position]
                barrier.wait()
                body = json.dumps(
                    {
                        "session_id": "http-conc",
                        "batch_key": "http-conc-bk",
                        "cutoff_ts": cutoff,
                        "chunk_index": index,
                        "total_chunks": len(chunks),
                        "frames": [f.to_dict() for f in chunks[index]],
                    }
                ).encode("utf-8")
                req = Request(
                    f"http://127.0.0.1:{port}/api/v1/membranes/commit",
                    data=body,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req, timeout=10) as resp:
                    ack = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(ack["mode"], "chunk_accepted")

            with ThreadPoolExecutor(max_workers=6) as pool:
                list(pool.map(post_chunk, range(len(chunks))))

            final_req = Request(
                f"http://127.0.0.1:{port}/api/v1/membranes/ingest/finalize",
                data=json.dumps({"session_id": "http-conc"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(final_req, timeout=10) as resp:
                receipt = json.loads(resp.read().decode("utf-8"))

            ref_pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
            try:
                ref = ref_pipe.commit_lot("ref-http", lot, cutoff, expected_revision=0)
            finally:
                ref_pipe.close()
            self.assertEqual(receipt["reduction_digest"], ref["reduction_digest"])
            self.assertEqual(receipt["active_weights"], ref["active_weights"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            pipe.close()

    def test_commit_endpoint_finalize_only_without_batch_key_or_cutoff(self) -> None:
        disp, pipe = self._dispatcher()
        try:
            lot = generate_synthetic_uf_lot(count=16, seed=6161)
            cutoff = max(f.cip_cycle_ts for f in lot)
            sid = "commit-final-only"
            for index, chunk in enumerate(_chunks(lot, 4)):
                body = json.dumps(
                    {
                        "session_id": sid,
                        "batch_key": "commit-final-bk",
                        "cutoff_ts": cutoff,
                        "chunk_index": index,
                        "total_chunks": 4,
                        "frames": [f.to_dict() for f in chunk],
                    }
                ).encode("utf-8")
                status, ack = disp.dispatch("POST", "/api/v1/membranes/commit", body)
                self.assertEqual(status, 200, ack)
            # Natural continuation: final marker via the same existing endpoint,
            # omitting batch_key and cutoff; the persisted session contract wins.
            final_body = json.dumps({"session_id": sid, "final": True}).encode("utf-8")
            status, receipt = disp.dispatch("POST", "/api/v1/membranes/commit", final_body)
            self.assertEqual(status, 200, receipt)
            self.assertEqual(receipt["session_status"], "COMMITTED")
            ref_pipe = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
            try:
                ref = ref_pipe.commit_lot("ref", lot, cutoff, expected_revision=0)
            finally:
                ref_pipe.close()
            self.assertEqual(receipt["reduction_digest"], ref["reduction_digest"])
        finally:
            pipe.close()

    def test_ingest_create_endpoint_with_inline_chunk_and_list(self) -> None:
        disp, pipe = self._dispatcher()
        try:
            lot = generate_synthetic_uf_lot(count=10, seed=424242)
            cutoff = max(f.cip_cycle_ts for f in lot)
            body = json.dumps(
                {
                    "session_id": "create-inline",
                    "batch_key": "create-inline-bk",
                    "cutoff_ts": cutoff,
                    "combine_mode": "system",
                    "frames": [f.to_dict() for f in lot[:5]],
                    "chunk_index": 0,
                    "total_chunks": 2,
                }
            ).encode("utf-8")
            status, payload = disp.dispatch(
                "POST", "/api/v1/membranes/ingest/sessions", body
            )
            self.assertEqual(status, 200, payload)
            self.assertEqual(payload["mode"], "session_created")
            self.assertEqual(payload["session"]["combine_policy"], "auto")  # type: ignore[index]
            self.assertEqual(payload["session"]["chunk_count"], 1)  # type: ignore[index]
            self.assertEqual(payload["chunk_ack"]["mode"], "chunk_accepted")  # type: ignore[index]

            list_status, listed = disp.dispatch(
                "GET", "/api/v1/membranes/ingest/sessions?status=OPEN"
            )
            self.assertEqual(list_status, 200)
            self.assertIn("create-inline", [s["session_id"] for s in listed["sessions"]])  # type: ignore[index]
        finally:
            pipe.close()

    def test_routes_advertise_resume_endpoints(self) -> None:
        disp, pipe = self._dispatcher()
        try:
            status, routes = disp.dispatch("GET", "/routes")
            self.assertEqual(status, 200)
            paths = {route["path"] for route in routes["routes"]}  # type: ignore[index]
            self.assertIn("/api/v1/membranes/ingest/sessions", paths)
            self.assertIn("/api/v1/membranes/ingest/chunks", paths)
            self.assertIn("/api/v1/membranes/ingest/finalize", paths)
            self.assertIn("/api/v1/membranes/resume", paths)
        finally:
            pipe.close()

    def test_pad_placeholder_commit_via_http_is_noop_and_alias_parsed(self) -> None:
        disp, pipe = self._dispatcher()
        try:
            pad_row = {
                "skid_bank": "SKID-DIL",
                "housing_id": "FLUSH-1",
                "tick_id": 999_001,
                "cip_cycle_ts": 1_700_000_000,
                "tmp_bar": 3.1,
                "crossflow_ms": 0.9,
                "protein_solids_pct": 7.0,
                "feed_temp_c": 19.0,
                "flux_decay_lmh": 0.1,
                "frame_kind": "flush_placeholder",
                "housing_weight": 1.0,
            }
            body = json.dumps(
                {"batch_key": "http-pad-resend", "cutoff_ts": 1_700_000_000, "frames": [pad_row, pad_row]}
            ).encode("utf-8")
            status, payload = disp.dispatch("POST", "/api/v1/membranes/commit", body)
            self.assertEqual(status, 200, payload)
            self.assertEqual(payload["status"], "NO_ACCEPTED_FRAMES")
            self.assertEqual(payload["revision_id"], 0)

            status_s, state = disp.dispatch("GET", "/api/v1/membranes/state")
            self.assertEqual(status_s, 200)
            self.assertEqual(state["active_revision"], 0)
            self.assertEqual(state["ledger"]["committed_batches"], 0)  # type: ignore[index]

            # Unknown session finalize -> 404.
            s404, err = disp.dispatch(
                "POST",
                "/api/v1/membranes/ingest/finalize",
                json.dumps({"session_id": "does-not-exist"}).encode("utf-8"),
            )
            self.assertEqual(s404, 404)
            self.assertEqual(err["error"], "IngestSessionNotFound")

            # Generic vendor-style resume path is tolerated.
            chunk_body = json.dumps(
                {
                    "session_id": "generic-path",
                    "cutoff_ts": 1_700_000_000,
                    "chunk_index": 0,
                    "frames": [pad_row],
                }
            ).encode("utf-8")
            s_alias, ack = disp.dispatch("POST", "/api/v1/membranes/chunk-upload", chunk_body)
            self.assertEqual(s_alias, 200, ack)
            self.assertEqual(ack["mode"], "chunk_accepted")
        finally:
            pipe.close()


if __name__ == "__main__":
    unittest.main()
