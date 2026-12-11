"""Deterministic end-to-end replay of flash-interruption resume scenarios.

Used by the `resume-replay` CLI and as an executable specification of the
four acceptance behaviours:

1. Chunk checkpoints survive a simulated process restart and are all counted
   in the final estimate (bit-identical to one whole-batch commit).
2. Concurrent, out-of-order chunk delivery from one skid set is parity-safe.
3. Re-sent flush placeholders never advance the formal ledger.
4. The system chooses combined vs separate scope and records the basis.
"""

from __future__ import annotations

import random
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from whey_uf_flux_batch.flux_parity_audit.service import generate_synthetic_uf_lot
from whey_uf_flux_batch.pipeline import PipelineConfig, WheyUfFluxPipeline
from whey_uf_flux_batch.permeate_lot_slice.contracts import PermeateFrame

from .service import ResumableIngestService


def _split_chunks(frames: tuple[PermeateFrame, ...], count: int) -> list[tuple[PermeateFrame, ...]]:
    size = max(1, (len(frames) + count - 1) // count)
    return [frames[i : i + size] for i in range(0, len(frames), size)]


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


def _concurrent_upload(service: ResumableIngestService, session_id: str, chunks: list[tuple[PermeateFrame, ...]]) -> None:
    order = list(range(len(chunks)))
    random.Random(20261211).shuffle(order)
    barrier = threading.Barrier(len(chunks))

    def _send(position: int) -> dict[str, Any]:
        index = order[position]
        barrier.wait()
        return service.upload_chunk(
            session_id,
            chunks[index],
            chunk_id=f"chunk-{index:02d}",
            chunk_index=index,
            total_chunks=len(chunks),
        )

    with ThreadPoolExecutor(max_workers=max(2, len(chunks))) as pool:
        acks = list(pool.map(_send, range(len(chunks))))
    if any(ack["replayed"] for ack in acks):
        raise AssertionError("fresh concurrent chunks must all be stored once")


def run_resume_replay(items: int = 48) -> dict[str, Any]:
    """Execute the full resume/combine/pad scenario and return a structured report."""
    if items <= 0:
        raise ValueError("items must be positive")
    checks: dict[str, Any] = {}
    details: dict[str, Any] = {}

    with tempfile.TemporaryDirectory(prefix="whey-resume-") as tmp:
        db_path = Path(tmp) / "resume_ledger.sqlite3"

        # ---- Scenario A: concurrent shuffled chunks + restart + parity ----
        lot = generate_synthetic_uf_lot(count=max(24, items), seed=2026)
        cutoff = max(frame.cip_cycle_ts for frame in lot)
        chunks = _split_chunks(lot, 8)

        pipe1 = WheyUfFluxPipeline(PipelineConfig(db_path=str(db_path)))
        svc1 = ResumableIngestService(pipe1)
        svc1.start_session(
            session_id="replay-parity",
            batch_key="replay-parity-lot",
            cutoff_ts=cutoff,
            expected_revision=0,
            combine_policy="auto",
        )
        _concurrent_upload(svc1, "replay-parity", chunks)
        progress_before_crash = svc1.get_status("replay-parity")
        pipe1.close()  # simulated service flash disconnect / process restart

        pipe2 = WheyUfFluxPipeline(PipelineConfig(db_path=str(db_path)))
        svc2 = ResumableIngestService(pipe2)
        recovered = svc2.get_status("replay-parity")
        finalized = svc2.finalize("replay-parity")
        pipe2.close()

        ref = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        try:
            reference = ref.commit_lot(
                batch_key="reference-full-lot",
                raw_frames=lot,
                cutoff_ts=cutoff,
                expected_revision=0,
                cip_stage=0,
            )
        finally:
            ref.close()

        parity_digest = finalized["reduction_digest"] == reference["reduction_digest"]
        parity_weights = list(finalized["active_weights"]) == list(reference["active_weights"])
        parity_polyak = list(finalized["polyak_weights"]) == list(reference["polyak_weights"])
        scope_a = finalized["combine_scope"]
        checks["restart_recovered_all_chunks"] = (
            recovered["chunk_count"] == len(chunks) and recovered["raw_frame_count"] == len(lot)
        )
        checks["concurrent_shuffled_final_equals_full_batch"] = (
            parity_digest and parity_weights and parity_polyak
        )
        checks["compatible_skids_combined"] = scope_a == "combined"
        details["scenario_a"] = {
            "progress_before_crash": {
                "chunk_count": progress_before_crash["chunk_count"],
                "raw_frame_count": progress_before_crash["raw_frame_count"],
            },
            "recovered": {
                "chunk_count": recovered["chunk_count"],
                "raw_frame_count": recovered["raw_frame_count"],
            },
            "final_scope": scope_a,
            "decision": finalized["combine_decision"],
            "digest_match": parity_digest,
            "weights_match": parity_weights and parity_polyak,
            "receipt_basis": finalized["combine_basis"],
            "digest": finalized["reduction_digest"],
            "reference_digest": reference["reduction_digest"],
        }

        # ---- Scenario B: divergent concentrate/dilute skids -> system split ----
        db_b = Path(tmp) / "combine_ledger.sqlite3"
        conc = _regime_lot("SKID-CONC", 12, seed=11, solids_range=(18.0, 26.0), decay_bias=0.35)
        dil = _regime_lot("SKID-DIL", 12, seed=22, solids_range=(5.0, 9.0), decay_bias=-0.25)
        pads = (
            PermeateFrame(
                "SKID-CONC", "FLUSH", 900_001, cutoff, float("nan"), 9.0, -1.0,
                float("inf"), 0.0, True, 0.0,
            ),
            PermeateFrame(
                "SKID-DIL", "FLUSH", 900_002, cutoff, 3.0, 0.8, 7.0, 18.0, 0.2, True, 1.0,
            ),
        )
        mixed = conc + dil + pads
        cutoff_b = max(f.cip_cycle_ts for f in conc + dil)
        chunks_b = _split_chunks(mixed, 5)

        pipe_b = WheyUfFluxPipeline(PipelineConfig(db_path=str(db_b)))
        svc_b = ResumableIngestService(pipe_b)
        svc_b.start_session(
            session_id="replay-combine",
            batch_key="replay-combine-lot",
            cutoff_ts=cutoff_b,
            expected_revision=0,
            combine_policy="auto",
        )
        _concurrent_upload(svc_b, "replay-combine", chunks_b)
        combined_receipt = svc_b.finalize("replay-combine")

        ref_b = WheyUfFluxPipeline(PipelineConfig(db_path=":memory:"))
        try:
            ref_conc = ref_b.commit_lot(
                "ref-conc", conc, cutoff_b, expected_revision=0, cip_stage=0
            )
            ref_dil = ref_b.commit_lot(
                "ref-dil", dil, cutoff_b, expected_revision=ref_conc["revision_id"], cip_stage=0
            )
            ref_final_state = ref_b.state_snapshot()["scheduler"]
        finally:
            ref_b.close()
        pipe_b.close()

        commit_by_skid = {item["skid_bank"]: item for item in combined_receipt["commits"]}
        split_decision = combined_receipt["combine_decision"] == "SEPARATE"
        split_basis_codes = [
            check["code"] for check in combined_receipt["combine"]["basis"] if not check["passed"]
        ]
        conc_match = commit_by_skid["SKID-CONC"]["reduction_digest"] == ref_conc["reduction_digest"]
        dil_match = commit_by_skid["SKID-DIL"]["reduction_digest"] == ref_dil["reduction_digest"]
        checks["divergent_skids_split_with_basis"] = (
            split_decision and bool(split_basis_codes) and conc_match and dil_match
        )
        details["scenario_b"] = {
            "scope": combined_receipt["combine_scope"],
            "decision": combined_receipt["combine_decision"],
            "failed_basis_codes": split_basis_codes,
            "basis_summary": combined_receipt["combine_basis"],
            "skid_digest_matches_own_whole_lot": {"SKID-CONC": conc_match, "SKID-DIL": dil_match},
            "revision_chain": [item["revision_id"] for item in combined_receipt["commits"]],
            "final_weights_match_reference_chain": (
                list(combined_receipt["commits"][-1]["polyak_weights"])
                == list(ref_final_state["polyak_weights"])
            ),
        }

        # ---- Scenario C: repeated flush placeholders never mutate ledger ----
        db_c = Path(tmp) / "pad_ledger.sqlite3"
        pipe_c = WheyUfFluxPipeline(PipelineConfig(db_path=str(db_c)))
        svc_c = ResumableIngestService(pipe_c)
        svc_c.start_session(
            session_id="replay-pads",
            batch_key="replay-pad-only",
            cutoff_ts=cutoff_b,
            expected_revision=0,
            combine_policy="auto",
        )
        pad_chunk = pads
        ack1 = svc_c.upload_chunk("replay-pads", pad_chunk, chunk_id="pad-resend-1", chunk_index=0)
        ack2 = svc_c.upload_chunk("replay-pads", pad_chunk, chunk_id="pad-resend-1", chunk_index=0)
        ack3 = svc_c.upload_chunk(
            "replay-pads", (pads[0],), chunk_id="pad-resend-2", chunk_index=1
        )
        pad_receipt = svc_c.finalize("replay-pads")
        state_after_c = pipe_c.state_snapshot()
        stats_after = state_after_c["ledger"]
        # Re-finalize is an idempotent replay with the same non-mutating receipt.
        pad_receipt_again = svc_c.finalize("replay-pads")
        pipe_c.close()

        checks["flush_placeholder_resend_idempotent"] = (
            ack1["stored_new"] is True and ack2["replayed"] is True and ack3["stored_new"] is True
        )
        checks["pad_only_finalize_skips_ledger"] = (
            pad_receipt["session_status"] == "EMPTY"
            and pad_receipt["revision_id"] == 0
            and state_after_c["active_revision"] == 0
            and stats_after["committed_batches"] == 0
            and pad_receipt_again["session_status"] == "EMPTY"
        )
        details["scenario_c"] = {
            "ack1_stored_new": ack1["stored_new"],
            "ack2_replayed": ack2["replayed"],
            "ack3_stored_new": ack3["stored_new"],
            "receipt_status": pad_receipt["status"],
            "dropped_flush_pad": pad_receipt["dropped_flush_pad"],
            "ledger_after": stats_after,
            "active_revision_after": state_after_c["active_revision"],
        }

    passed = all(checks.values())
    return {
        "command": "resume-replay",
        "passed": passed,
        "checks": checks,
        "details": details,
        "rule_version": "combine-scope-v1",
    }
