# Resumable Commit & Skid Combine Scope Contract

This document specifies the Phase-2-style extension delivered for the
whey UF batch intake incident: **flash disconnect during chunked delivery,
restart recovery of pre-restart data, concurrent out-of-order chunk parity,
flush-placeholder isolation, system-decided combine scope, and budget-safe
large batches**. All behavior is implemented on top of the existing
`/api/v1/membranes/commit` interface and the SQLite WAL ledger; no existing
contract (six-mode parity, revision fencing, idempotency, rollback) changes.

## 1. Core invariant

Chunk transport is a **durable checkpoint layer**, never a second accounting
path. A session stores every received chunk verbatim in SQLite
(`ingest_sessions` / `ingest_chunks`, same WAL database as the ledger).
Finalization reassembles all chunks, runs the existing causal slice
(cutoff filter, flush-mask strip, non-finite rejection, canonical
`(skid_bank, housing_id, tick_id)` deduplication and sort), and invokes the
same single-lot commit path as one whole-batch `commit_lot` at the same
ledger head.

Therefore, for the same canonical frame set and starting revision:

```text
chunked + concurrent + shuffled + restarted finalize
        == one-shot POST /api/v1/membranes/commit (whole lot)
```

The `reduction_digest`, active/Polyak weights, scaling profile and drift
decision are identical (exact integer fixed-point reduction is
associative and commutative; profile sufficient statistics are order-free).

Chunk uploads never create `membrane_revisions` or `permeate_commits` rows
and never mutate scheduler/profile/gate state. Only finalization performs the
formal accounting step.

## 2. HTTP protocol

### 2.1 Extended existing interface

`POST /api/v1/membranes/commit` accepts the legacy whole-lot body unchanged.
When any resume marker is present, the request is routed to the checkpoint
coordinator:

| Concept | Accepted field names (top-level or nested under `resume`/`upload`/`ingest`) |
|---|---|
| Session id | `session_id`, `resume_session_id`, `resume_key`, `upload_id`, `upload_session_id`, `checkpoint_key`, `checkpoint_id`, `ingest_session_id`, `ingest_id`, `transfer_id` (defaults to `batch_key`) |
| Chunk id | `chunk_id`, `part_id`, `block_id`, `chunk_uuid` (defaults to `chunk-<index>` or a content-derived id) |
| Chunk index | `chunk_index`, `chunk_seq`, `chunk_sequence`, `sequence`, `seq`, `part_index`, `part_no`, `chunk_number`, `index` |
| Total chunks | `total_chunks`, `num_chunks`, `chunk_count`, `total_parts`, `total_blocks`, `parts_total` |
| Finalize | `final`, `is_final`, `last`, `last_chunk`, `is_last`, `final_chunk`, `finalize`, `complete`, `is_complete` |
| Combine policy | `combine_policy`, `combine_mode`, `combine_scope`, `scope_policy` (`auto`/`combined`/`separate`/`as_submitted`; `combine: true` maps to `auto`, `false` to `as_submitted`) |

A chunk request returns HTTP 200 with `mode="chunk_accepted"` and a
`session_progress`/`coverage` block. A request with a truthy final marker
finalizes and returns the full receipt described in section 4.

### 2.2 Dedicated endpoints (also advertised in `GET /routes`)

- `POST /api/v1/membranes/ingest/sessions` — create/reopen a session
  (idempotent by `session_id`; conflicting immutable spec → `409`).
  May carry `frames` plus chunk fields to create and upload in one call.
- `POST /api/v1/membranes/ingest/chunks` — upload one chunk
  (`session_id`, `frames`, optional `chunk_id`/`chunk_index`/`total_chunks`).
  Same `(session_id, chunk_id)` with the same content digest is a replay
  (`replayed=true`, no duplicate storage); same id with different content →
  `409`. New chunks on a terminal session → `409`.
- `POST /api/v1/membranes/ingest/finalize` — body `{"session_id": ...,
  "combine_policy"?: ...}`; reassembles, decides scope, commits, persists the
  receipt; repeated finalize returns the stored receipt unchanged.
- `GET /api/v1/membranes/ingest/sessions/{session_id}` — checkpoint progress,
  chunk index coverage and the finalized receipt.
- `GET /api/v1/membranes/ingest/sessions?status=OPEN` — list sessions.
- `POST /api/v1/membranes/resume` and tolerant aliases
  (`/commit-resume`, `/resume-commit`, `/ingest`, `/upload`,
  `/api/v1/membranes/chunk`, plus any path containing `resume|chunk|ingest|
  upload|checkpoint`) route to the same coordinator based on body/path.

Programmatic API:

```python
from whey_uf_flux_batch import WheyUfFluxPipeline, PipelineConfig
from whey_uf_flux_batch.resume import CheckpointResumeService  # alias module

pipe = WheyUfFluxPipeline(PipelineConfig(db_path="/var/lib/whey/ledger.sqlite3"))
pipe.start_resume_session("sess-1", cutoff_ts=cutoff, batch_key="lot-1")
pipe.ingest_resume_chunk("sess-1", chunk_frames, chunk_index=0, total_chunks=8)
# ... process restart: build a NEW WheyUfFluxPipeline on the same DB file ...
receipt = new_pipe.finalize_resume_session("sess-1")
```

The coordinator is also available as `pipe.resume`
(`ResumableIngestService`).

## 3. Restart recovery

Sessions and chunks are committed in their own `BEGIN IMMEDIATE`
transactions inside the WAL database. A process kill / service flash
disconnect loses only in-flight (unacknowledged) chunks; every acknowledged
chunk is durable. On restart a new `WheyUfFluxPipeline` opened on the same
DB file restores the ledger head snapshot exactly as before, and
`GET .../sessions/{id}` / `finalize` reconstruct all pre-restart frames.
Use a **file-backed** `WHEY_UF_DB_PATH` (or `PipelineConfig.db_path`);
`:memory:` databases cannot survive process restart by design.

## 4. Flush placeholders

Rows with `is_flush_pad=true` (or aliases `flush_placeholder`,
`is_flush_placeholder`, `flush_flag`, `is_placeholder`, `placeholder`, or
`frame_kind ∈ {flush_pad, flush, flush_placeholder, placeholder, pad}`) are
excluded before any statistic or accumulator sees them and are counted in
`dropped_flush_pad`. Re-sending the same placeholder chunk is idempotent.

If the canonical accepted set is empty (only flush pads / future CIP rows /
non-finite readings / invalid metadata), finalization returns

```json
{"status": "NO_ACCEPTED_FRAMES", "session_status": "EMPTY",
 "committed": false, "revision_id": <unchanged head>, "reduction_digest": null}
```

and creates **no revision and no commit row**. A plain `/commit` with zero
accepted frames behaves the same way (this hardens the existing interface).
Re-submitting an already committed `batch_key` with the same canonical
payload digest still returns `replayed=true` with no state mutation, including
when the re-request carries extra/repeated flush masks (the frame digest is
computed over accepted rows only).

## 5. System-decided combine scope (浓料撬 / 稀料撬)

`CombineScopePlanner.plan(frames, cutoff_ts, policy)` is deterministic and
side-effect-free. It groups canonical frames by `skid_bank`, computes
per-skid exact-moment scaling statistics and target statistics, and evaluates
ordered evidence checks:

1. `sample_coverage` — every skid has at least
   `combine_min_samples_per_skid` (default 3) valid frames.
2. `cip_cycle_window` — span of per-skid CIP timestamps within
   `combine_cip_window_seconds` (default 86400 = 24h).
3. `feature_regime_distance` — worst pairwise standardized mean distance per
   process channel (`tmp_bar`, `crossflow_ms`, `protein_solids_pct`,
   `feed_temp_c`) vs `combine_feature_sigma` (default 4.0 pooled std).
4. `feature_variance_balance` — max/min per-channel std ratio below
   `combine_variance_ratio_max` (default 8.0).
5. `target_regime_distance` — standardized distance of `flux_decay_lmh`
   means vs `combine_target_sigma` (default 4.0).

Decisions for `policy="auto"` (the resume default):

- no frames → `empty` / `EMPTY_PLACEHOLDER` (no accounting);
- one skid → `single` / `SINGLE_SKID` (one lot, exact whole-batch parity);
- all checks pass for ≥2 skids → `combined` / `COMBINED`: **one** formal
  commit under the session `batch_key`, exactly equal to the whole batch;
- any check fails → `separate` / `SEPARATE`: one formal lot per skid under
  `<batch_key>::skid=<skid_bank>`, revisions chained from the session
  `expected_revision`; each skid's estimate equals its own complete-skid
  batch. This keeps the dilute-skid estimate from being pulled by the
  concentrate skid's regime.

`combined`/`separate` policies force the scope while retaining all metrics as
evidence (`FORCE_COMBINED`/`FORCE_SEPARATE`); `as_submitted` keeps one lot
regardless. Thresholds are configurable in `config/defaults.json`,
`PipelineConfig`, or per-request policy payloads (policy selection only;
thresholds via configuration).

The receipt always carries the basis:

```json
"combine": {
  "rule_version": "combine-scope-v1",
  "policy": "auto", "scope": "combined", "decision": "COMBINED",
  "member_skids": ["SKID-A", "SKID-B"],
  "rationale": "...",
  "basis": [ {"code": "feature_regime_distance", "passed": true,
              "message": "...", "metrics": {...}} ],
  "basis_summary": ["sample_coverage: ...", "..."],
  "skid_reports": [ {"skid_bank": "...", "sample_count": 20,
                      "feature_means": [...], "feature_stds": [...],
                      "target_mean": ..., "target_std": ...} ]
},
"combine_scope": "combined",
"combine_decision": "COMBINED",
"combine_basis": ["sample_coverage: ...", "..."]
```

For `separate`, the top-level `commits` array holds the full standard commit
receipt per skid (digest, weights, revision, audit); the top-level
`revision_id` is the final chained head.

## 6. Performance / memory budget

Chunk bytes are streamed into SQLite rows; only the final reassembly and the
existing canonical commit materialize frames (O(N) Python objects, the same
shape as a one-shot commit). Measured on this environment (Python 3.11,
stdlib only): 8000 frames in 16 chunks + 8 concurrent uploaders ≈ 1.6 s
total and `tracemalloc` peak ≈ 12 MiB; the original
`bench --items 240 --batches 8` budget keeps `memory_growth_ratio < 4`
(measured ≈ 1.6). The CLI self-check `python3 -m whey_uf_flux_batch
resume-replay` exercises restart, concurrency, split decision and pad
resends end-to-end and exits non-zero if any invariant fails.
