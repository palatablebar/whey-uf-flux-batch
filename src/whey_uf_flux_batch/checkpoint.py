"""Checkpoint-resume alias module for the membrane housing commit interface.

Re-exports the canonical `resumable_ingest` implementation under the
checkpoint vocabulary used by the operational runbook.
"""

from __future__ import annotations

from whey_uf_flux_batch.resumable_ingest.contracts import (
    COMBINE_RULE_VERSION,
    CombinePlan,
    ResumeEnvelope,
)
from whey_uf_flux_batch.resumable_ingest.planner import CombineScopePlanner, CombineScopeThresholds
from whey_uf_flux_batch.resumable_ingest.replay import run_resume_replay
from whey_uf_flux_batch.resumable_ingest.service import ResumableIngestService

CheckpointStore = ResumableIngestService
CheckpointCoordinator = ResumableIngestService
CheckpointResumeService = ResumableIngestService
CheckpointManager = ResumableIngestService
ResumeManager = ResumableIngestService
ScopePlanner = CombineScopePlanner

__all__ = [
    "COMBINE_RULE_VERSION",
    "CheckpointCoordinator",
    "CheckpointManager",
    "CheckpointResumeService",
    "CheckpointStore",
    "CombinePlan",
    "CombineScopePlanner",
    "CombineScopeThresholds",
    "ResumeEnvelope",
    "ResumeManager",
    "ResumableIngestService",
    "ScopePlanner",
    "run_resume_replay",
]
