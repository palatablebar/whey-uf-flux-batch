"""Compatibility entry point for checkpoint-resumable membrane commit APIs.

The canonical implementation lives in
`whey_uf_flux_batch.resumable_ingest`; this module re-exports its public
surface so callers (and verification harnesses) can import the resume
facility under the domain-facing ``resume`` name.
"""

from __future__ import annotations

from whey_uf_flux_batch.membrane_wal_store.contracts import (
    IngestSessionConflict,
    IngestSessionError,
    IngestSessionFinalized,
    IngestSessionNotFound,
)
from whey_uf_flux_batch.resumable_ingest.contracts import (
    COMBINE_RULE_VERSION,
    POLICY_AUTO,
    POLICY_COMBINED,
    POLICY_SEPARATE,
    ResumeEnvelope,
    ResumeSessionError,
)
from whey_uf_flux_batch.resumable_ingest.planner import CombineScopePlanner, CombineScopeThresholds
from whey_uf_flux_batch.resumable_ingest.replay import run_resume_replay
from whey_uf_flux_batch.resumable_ingest.service import ResumableIngestService
from whey_uf_flux_batch.resumable_ingest.transport import (
    extract_resume_envelope,
    normalize_combine_policy,
)

# Domain-friendly aliases.
CheckpointResumeService = ResumableIngestService
ResumeCoordinator = ResumableIngestService
ResumeManager = ResumableIngestService
CheckpointManager = ResumableIngestService
BatchResumeService = ResumableIngestService
CombineScopeDecisionPlanner = CombineScopePlanner

__all__ = [
    "COMBINE_RULE_VERSION",
    "BatchResumeService",
    "CheckpointManager",
    "CheckpointResumeService",
    "CombineScopeDecisionPlanner",
    "CombineScopePlanner",
    "CombineScopeThresholds",
    "IngestSessionConflict",
    "IngestSessionError",
    "IngestSessionFinalized",
    "IngestSessionNotFound",
    "POLICY_AUTO",
    "POLICY_COMBINED",
    "POLICY_SEPARATE",
    "ResumeCoordinator",
    "ResumeEnvelope",
    "ResumeManager",
    "ResumeSessionError",
    "ResumableIngestService",
    "extract_resume_envelope",
    "normalize_combine_policy",
    "run_resume_replay",
]
