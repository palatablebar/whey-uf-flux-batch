"""Contracts for checkpoint-resumable membrane lot ingestion and combine scope."""

from __future__ import annotations

from dataclasses import dataclass, field

# Re-exported persistence-layer errors so callers can import resume errors
# from a single domain package.
from whey_uf_flux_batch.membrane_wal_store.contracts import (
    IngestSessionConflict,
    IngestSessionError,
    IngestSessionFinalized,
    IngestSessionNotFound,
)

__all__ = [
    "COMBINE_RULE_VERSION",
    "DECISION_AS_SUBMITTED",
    "DECISION_COMBINED",
    "DECISION_EMPTY",
    "DECISION_FORCE_COMBINED",
    "DECISION_FORCE_SEPARATE",
    "DECISION_SEPARATE",
    "DECISION_SINGLE",
    "POLICY_AUTO",
    "POLICY_AS_SUBMITTED",
    "POLICY_COMBINED",
    "POLICY_SEPARATE",
    "SCOPE_COMBINED",
    "SCOPE_EMPTY",
    "SCOPE_SEPARATE",
    "SCOPE_SINGLE",
    "SESSION_COMMITTED",
    "SESSION_EMPTY",
    "SESSION_FINALIZING",
    "SESSION_OPEN",
    "VALID_POLICIES",
    "BasisCheck",
    "CombinePlan",
    "ResumeEnvelope",
    "ResumeSessionError",
    "SkidScopeReport",
    "IngestSessionConflict",
    "IngestSessionError",
    "IngestSessionFinalized",
    "IngestSessionNotFound",
]

# Combine policies accepted by the resume/commit envelope.
POLICY_AUTO = "auto"
POLICY_COMBINED = "combined"
POLICY_SEPARATE = "separate"
POLICY_AS_SUBMITTED = "as_submitted"

VALID_POLICIES: frozenset[str] = frozenset(
    {POLICY_AUTO, POLICY_COMBINED, POLICY_SEPARATE, POLICY_AS_SUBMITTED}
)

# Decision / scope vocabulary surfaced in receipts.
SCOPE_COMBINED = "combined"
SCOPE_SEPARATE = "separate"
SCOPE_SINGLE = "single"
SCOPE_EMPTY = "empty"

DECISION_COMBINED = "COMBINED"
DECISION_SEPARATE = "SEPARATE"
DECISION_SINGLE = "SINGLE_SKID"
DECISION_FORCE_COMBINED = "FORCE_COMBINED"
DECISION_FORCE_SEPARATE = "FORCE_SEPARATE"
DECISION_AS_SUBMITTED = "AS_SUBMITTED"
DECISION_EMPTY = "EMPTY_PLACEHOLDER"

SESSION_OPEN = "OPEN"
SESSION_FINALIZING = "FINALIZING"
SESSION_COMMITTED = "COMMITTED"
SESSION_EMPTY = "EMPTY"

COMBINE_RULE_VERSION = "combine-scope-v1"


class ResumeSessionError(IngestSessionError):
    """Resumable ingestion request cannot be completed."""


@dataclass(frozen=True, slots=True)
class ResumeEnvelope:
    """Normalized resume/chunk fields extracted from a commit-style request."""

    session_id: str | None
    chunk_id: str | None
    chunk_index: int | None
    total_chunks: int | None
    finalize: bool
    combine_policy: str | None
    is_resume: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "session_id": self.session_id,
            "chunk_id": self.chunk_id,
            "chunk_index": self.chunk_index,
            "total_chunks": self.total_chunks,
            "finalize": self.finalize,
            "combine_policy": self.combine_policy,
            "is_resume": self.is_resume,
        }


@dataclass(frozen=True, slots=True)
class BasisCheck:
    """One deterministic combine-scope compatibility check with its evidence."""

    code: str
    passed: bool
    message: str
    metrics: dict[str, object] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        return {"code": self.code, "passed": self.passed, "message": self.message, "metrics": self.metrics}


@dataclass(frozen=True, slots=True)
class SkidScopeReport:
    """Per-skid statistics driving the system-decided combine scope."""

    skid_bank: str
    sample_count: int
    cip_min_ts: int
    cip_max_ts: int
    feature_means: tuple[float, ...]
    feature_stds: tuple[float, ...]
    target_mean: float
    target_std: float
    zero_variance_channels: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "skid_bank": self.skid_bank,
            "sample_count": self.sample_count,
            "cip_min_ts": self.cip_min_ts,
            "cip_max_ts": self.cip_max_ts,
            "feature_means": list(self.feature_means),
            "feature_stds": list(self.feature_stds),
            "target_mean": round(self.target_mean, 12),
            "target_std": round(self.target_std, 12),
            "zero_variance_channels": list(self.zero_variance_channels),
        }


@dataclass(frozen=True, slots=True)
class CombinePlan:
    """System decision on the accounting scope for one reassembled lot."""

    policy: str
    scope: str
    decision: str
    member_skids: tuple[str, ...]
    basis: tuple[BasisCheck, ...]
    skid_reports: tuple[SkidScopeReport, ...]
    rule_version: str = COMBINE_RULE_VERSION
    rationale: str = ""

    @property
    def basis_messages(self) -> tuple[str, ...]:
        return tuple(f"{check.code}: {check.message}" for check in self.basis)

    def to_dict(self) -> dict[str, object]:
        return {
            "rule_version": self.rule_version,
            "policy": self.policy,
            "scope": self.scope,
            "decision": self.decision,
            "member_skids": list(self.member_skids),
            "rationale": self.rationale,
            "basis": [check.to_dict() for check in self.basis],
            "basis_summary": list(self.basis_messages),
            "skid_reports": [report.to_dict() for report in self.skid_reports],
        }
