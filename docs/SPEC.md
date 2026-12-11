# Technical Specification — Whey UF Flux Batch Engine

## 1. Telemetry & Feature Schema

Each incoming frame (`PermeateFrame`) represents one spiral-wound membrane housing reading:

| Field | Type | Constraints |
|---|---|---|
| `skid_bank` | `str` | Non-empty skid bank identifier (e.g., `SKID-A`) |
| `housing_id` | `str` | Non-empty pressure vessel identifier (e.g., `H-04`) |
| `tick_id` | `int` | Monotonic sample sequence identifier (`>= 0`) |
| `cip_cycle_ts` | `int` | Event timestamp in epoch seconds; filtered by `cip_cycle_ts <= cutoff_ts` |
| `tmp_bar` | `float` | Finite transmembrane pressure (bar) |
| `crossflow_ms` | `float` | Finite crossflow velocity (m/s) |
| `protein_solids_pct` | `float` | Finite whey protein solids concentration (%) |
| `feed_temp_c` | `float` | Finite retentate/feed temperature (°C) |
| `flux_decay_lmh` | `float` | Finite observed permeate flux decay rate |
| `is_flush_pad` | `bool` | `True` for flush-line or alignment padding rows (excluded from all math) |
| `housing_weight` | `float` | Finite positive weight (`> 0.0`) for valid rows |

## 2. Deterministic Fixed-Point Representation

- Unit scale: `SCALE_UNIT = 10**12` micro-flux units per floating-point unit.
- Quantization uses half-even integer rounding via exact `Decimal` conversion from finite Python floats.
- All batch reductions (`MergedFluxSummary`) compute a canonical SHA-256 `reduction_digest` over sorted housing IDs and integer accumulator fields.
- Parity contract: For any valid telemetry lot, executing in `single`, `micro`, `full`, `shuffled`, `sharded`, or `padded` modes MUST yield:
  - Identical `reduction_digest`
  - `max_abs_diff == 0.0` across active weights, Polyak weights, and normalized housing drift weights.

## 3. Revision & Rollback Fencing Contract

- Revisions start at `revision_id = 0` with zeroed weights and an unseeded scaling profile.
- Every commit requires `expected_revision == active_revision`; mismatch raises `RevisionConflictError` (HTTP `409`).
- Re-submitting an existing `batch_key` with the same canonical `payload_digest` returns `replayed=True` with no state mutation (HTTP `200`).
- Re-submitting an existing `batch_key` with a different `payload_digest` raises `IdempotencyConflictError` (HTTP `409`).
- `rollback(target_revision)` atomically:
  1. Persists a new monotonic ledger fence pointing to the restored snapshot of `target_revision` and marks superseded commits as `ROLLED_BACK`.
  2. Restores `flux_decay_norm` scaling profile to the target snapshot and fence revision.
  3. Discards any uncommitted staged gradient buffers in `fouling_grad_sched` and restores active/Polyak weights and step counter.
  4. Resets `gel_layer_gate` baseline and quarantine set to the target snapshot and fence revision.

## 4. HTTP Endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/healthz` | Service health and active revision metadata |
| `GET` | `/routes` | List all available HTTP routes |
| `POST` | `/api/v1/membranes/commit` | Submit a telemetry batch for deterministic commit; accepts a resume/chunk envelope (`session_id`/`resume_key`/`upload_id`, `chunk_index`, `total_chunks`, `final`) for checkpoint-continued ingestion |
| `POST` | `/api/v1/membranes/ingest/sessions` | Create or idempotently reopen a durable resumable ingest session |
| `POST` | `/api/v1/membranes/ingest/chunks` | Upload one idempotent, concurrency/out-of-order-safe chunk |
| `POST` | `/api/v1/membranes/ingest/finalize` | Reassemble checkpointed chunks, run the system combine-scope decision, and return the estimate receipt with explicit basis |
| `GET` | `/api/v1/membranes/ingest/sessions/{session_id}` | Inspect checkpoint progress, chunk coverage, and finalized receipt |
| `POST` | `/api/v1/membranes/resume` | Unified resume envelope alias of the extended `/commit` interface |
| `GET` | `/api/v1/membranes/state` | Query active weights, scale profile, drift status, and ledger counts |
| `POST` | `/api/v1/membranes/rollback` | Roll back pipeline and ledger state to a historical revision |
| `POST` | `/api/v1/membranes/parity` | Execute six-mode parity verification and return exact diff diagnostics |

Resumable ingestion guarantees and the combine-scope receipt contract are
specified in [RESUME_CONTRACT.md](RESUME_CONTRACT.md). Invariants:

- Chunk checkpoints persist in `ingest_sessions`/`ingest_chunks` inside the
  same SQLite WAL database; acknowledged chunks survive process restart and
  are all included in the final estimate.
- Finalization reassembles the canonical frame set and commits through the
  same single-lot path, so concurrent/out-of-order chunk delivery yields the
  identical `reduction_digest` and weights as the whole batch.
- Re-sent flush placeholders (`is_flush_pad=true` and accepted aliases) are
  masked before all math; a zero-accepted finalize returns
  `NO_ACCEPTED_FRAMES`/`EMPTY` without creating a revision or commit row.
- The system decides `combined` vs `separate` scope from deterministic
  evidence (`sample_coverage`, `cip_cycle_window`,
  `feature_regime_distance`, `feature_variance_balance`,
  `target_regime_distance`); every receipt carries `combine.scope`,
  `combine.decision`, and `combine.basis`.

## 5. CLI Interface

- `python3 -m whey_uf_flux_batch demo`: Runs a multi-lot commit, late withdrawal, and state inspection scenario, printing structured JSON.
- `python3 -m whey_uf_flux_batch bench --items 240 --batches 8`: Reports throughput (`items_per_sec`), P95 latency (`p95_ms`), and `tracemalloc` peak memory (`peak_kib`) at `N` and `2N` to verify bounded `O(N)` scaling.
- `python3 -m whey_uf_flux_batch fault-replay`: Executes six-mode parity, rollback buffer discard fencing, late-housing retraction parity, and idempotency conflict verification.
- `python3 -m whey_uf_flux_batch serve --host 127.0.0.1 --port 8000`: Launches `ThreadingHTTPServer`.

## 6. Deferred Phase-2 Capabilities

- Multi-process SQLite replication and external object-store snapshots for multi-plant historians.
- Automated CIP detergent dosage optimization tied to irreversible gel-layer resistance trends.
- Streaming WebSocket telemetry ingestion alongside batch HTTP commits.
