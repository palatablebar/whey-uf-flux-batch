"""System-decided combine scope for concentrated-skid and dilute-skid lots.

The planner never changes numerical results: it only decides whether the
canonical reassembled frame set is accounted as one combined lot or as one
formal lot per skid. Every decision carries deterministic evidence
(`BasisCheck` items) that is copied verbatim into the commit receipt.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from itertools import combinations

from whey_uf_flux_batch.flux_decay_norm.service import FluxDecayNormalizer
from whey_uf_flux_batch.permeate_lot_slice.contracts import FEATURE_KEYS, PermeateFrame

from .contracts import (
    DECISION_AS_SUBMITTED,
    DECISION_COMBINED,
    DECISION_EMPTY,
    DECISION_FORCE_COMBINED,
    DECISION_FORCE_SEPARATE,
    DECISION_SEPARATE,
    DECISION_SINGLE,
    POLICY_AUTO,
    POLICY_AS_SUBMITTED,
    POLICY_COMBINED,
    POLICY_SEPARATE,
    SCOPE_COMBINED,
    SCOPE_EMPTY,
    SCOPE_SEPARATE,
    SCOPE_SINGLE,
    BasisCheck,
    CombinePlan,
    SkidScopeReport,
)

__all__ = ["CombineScopePlanner", "CombineScopeThresholds"]


@dataclass(frozen=True, slots=True)
class CombineScopeThresholds:
    """Deterministic thresholds governing the system combine-scope decision."""

    min_samples_per_skid: int = 3
    cip_window_seconds: int = 86_400
    feature_mean_sigma: float = 4.0
    target_mean_sigma: float = 4.0
    variance_ratio_max: float = 8.0
    std_floor: float = 1e-6


def _mean_std(values: Sequence[float]) -> tuple[float, float]:
    n = len(values)
    if n == 0:
        return 0.0, 0.0
    mean = sum(values) / n
    variance = sum((value - mean) ** 2 for value in values) / n
    return mean, math.sqrt(max(variance, 0.0))


class CombineScopePlanner:
    """Decide `combined` vs `separate` accounting scope from canonical frames."""

    def __init__(
        self,
        thresholds: CombineScopeThresholds | None = None,
        min_variance_floor: float = 1e-12,
    ) -> None:
        self._thresholds = thresholds or CombineScopeThresholds()
        if self._thresholds.min_samples_per_skid < 1:
            raise ValueError("min_samples_per_skid must be positive")
        if self._thresholds.cip_window_seconds < 0:
            raise ValueError("cip_window_seconds must be non-negative")
        if self._thresholds.feature_mean_sigma <= 0:
            raise ValueError("feature_mean_sigma must be positive")
        if self._thresholds.target_mean_sigma <= 0:
            raise ValueError("target_mean_sigma must be positive")
        if self._thresholds.variance_ratio_max <= 1.0:
            raise ValueError("variance_ratio_max must exceed 1.0")
        self._normalizer = FluxDecayNormalizer(min_variance_floor=min_variance_floor)

    @property
    def thresholds(self) -> CombineScopeThresholds:
        return self._thresholds

    def build_skid_reports(self, frames: Sequence[PermeateFrame]) -> tuple[SkidScopeReport, ...]:
        """Compute deterministic per-skid regime statistics for evidence."""
        groups: dict[str, list[PermeateFrame]] = {}
        for frame in frames:
            groups.setdefault(frame.skid_bank, []).append(frame)
        reports: list[SkidScopeReport] = []
        for skid in sorted(groups):
            skid_frames = tuple(groups[skid])
            profile = self._normalizer.fit_profile(skid_frames, 0)
            target_mean, target_std = _mean_std(
                [float(frame.flux_decay_lmh) for frame in skid_frames]
            )
            reports.append(
                SkidScopeReport(
                    skid_bank=skid,
                    sample_count=len(skid_frames),
                    cip_min_ts=min(frame.cip_cycle_ts for frame in skid_frames),
                    cip_max_ts=max(frame.cip_cycle_ts for frame in skid_frames),
                    feature_means=tuple(profile.means),
                    feature_stds=tuple(profile.stds),
                    target_mean=target_mean,
                    target_std=target_std,
                    zero_variance_channels=tuple(profile.zero_variance_channels),
                )
            )
        return tuple(reports)

    @staticmethod
    def _max_pair_z(
        reports: Sequence[SkidScopeReport],
        value_getter,
    ) -> tuple[float, tuple[str, str] | None]:
        worst_z = 0.0
        worst_pair: tuple[str, str] | None = None
        for left, right in combinations(reports, 2):
            mean_a, std_a = value_getter(left)
            mean_b, std_b = value_getter(right)
            denom = max(abs(std_a), abs(std_b), 1e-6)
            z = abs(mean_a - mean_b) / denom
            if z > worst_z:
                worst_z, worst_pair = z, (left.skid_bank, right.skid_bank)
        return worst_z, worst_pair

    def _evidence_checks(
        self,
        reports: Sequence[SkidScopeReport],
        cutoff_ts: int,
    ) -> tuple[BasisCheck, ...]:
        t = self._thresholds
        checks: list[BasisCheck] = []

        counts = {report.skid_bank: report.sample_count for report in reports}
        below_minimum = [
            report.skid_bank for report in reports if report.sample_count < t.min_samples_per_skid
        ]
        checks.append(
            BasisCheck(
                code="sample_coverage",
                passed=not below_minimum,
                message=(
                    f"every skid has at least {t.min_samples_per_skid} valid canonical frames "
                    f"(counts={counts})"
                    if not below_minimum
                    else f"skids with fewer than {t.min_samples_per_skid} valid frames: {below_minimum}"
                ),
                metrics={
                    "min_samples_per_skid": t.min_samples_per_skid,
                    "sample_counts": counts,
                    "below_minimum": below_minimum,
                },
            )
        )

        cip_low = min(report.cip_min_ts for report in reports)
        cip_high = max(report.cip_max_ts for report in reports)
        cip_span = cip_high - cip_low
        checks.append(
            BasisCheck(
                code="cip_cycle_window",
                passed=cip_span <= t.cip_window_seconds,
                message=(
                    f"per-skid CIP timestamp span {cip_span}s is within {t.cip_window_seconds}s "
                    f"cutoff window (cutoff_ts={cutoff_ts})"
                    if cip_span <= t.cip_window_seconds
                    else f"CIP span {cip_span}s exceeds {t.cip_window_seconds}s; "
                    "skids belong to incompatible cycle windows"
                ),
                metrics={
                    "cip_span_seconds": cip_span,
                    "cip_min_ts": cip_low,
                    "cip_max_ts": cip_high,
                    "cutoff_ts": cutoff_ts,
                    "window_limit_seconds": t.cip_window_seconds,
                },
            )
        )

        channel_metrics: dict[str, object] = {}
        failed_channels: list[str] = []
        for idx, channel in enumerate(FEATURE_KEYS):
            z, pair = self._max_pair_z(
                reports, lambda report, i=idx: (report.feature_means[i], report.feature_stds[i])
            )
            channel_metrics[channel] = {
                "max_standardized_mean_distance": round(z, 6),
                "threshold_sigma": t.feature_mean_sigma,
                "worst_pair": list(pair) if pair else None,
            }
            if z > t.feature_mean_sigma:
                failed_channels.append(channel)
        checks.append(
            BasisCheck(
                code="feature_regime_distance",
                passed=not failed_channels,
                message=(
                    "all four process channels are within "
                    f"{t.feature_mean_sigma} pooled standard deviations across skids"
                    if not failed_channels
                    else f"process-regime divergence on channels {failed_channels}; "
                    "pooling would pull one skid's normalization/estimate off-track"
                ),
                metrics={"channels": channel_metrics, "failed_channels": failed_channels},
            )
        )

        variance_metrics: dict[str, object] = {}
        unbalanced_channels: list[str] = []
        for idx, channel in enumerate(FEATURE_KEYS):
            stds = [max(report.feature_stds[idx], t.std_floor) for report in reports]
            ratio = max(stds) / min(stds)
            variance_metrics[channel] = {
                "max_std_ratio": round(ratio, 6),
                "limit": t.variance_ratio_max,
            }
            if ratio > t.variance_ratio_max:
                unbalanced_channels.append(channel)
        checks.append(
            BasisCheck(
                code="feature_variance_balance",
                passed=not unbalanced_channels,
                message=(
                    f"per-channel std ratios stay below {t.variance_ratio_max} across skids"
                    if not unbalanced_channels
                    else f"extreme variance imbalance on channels {unbalanced_channels}"
                ),
                metrics={"channels": variance_metrics, "unbalanced_channels": unbalanced_channels},
            )
        )

        target_z, target_pair = self._max_pair_z(
            reports, lambda report: (report.target_mean, report.target_std)
        )
        checks.append(
            BasisCheck(
                code="target_regime_distance",
                passed=target_z <= t.target_mean_sigma,
                message=(
                    f"flux-decay target means agree within {t.target_mean_sigma} pooled std "
                    f"(max z={target_z:.3f})"
                    if target_z <= t.target_mean_sigma
                    else f"flux-decay regimes diverge (max z={target_z:.3f} > "
                    f"{t.target_mean_sigma}, pair={target_pair}); dilute-skid estimate would drift"
                ),
                metrics={
                    "max_standardized_mean_distance": round(target_z, 6),
                    "threshold_sigma": t.target_mean_sigma,
                    "worst_pair": list(target_pair) if target_pair else None,
                    "target_means": {r.skid_bank: round(r.target_mean, 6) for r in reports},
                    "target_stds": {r.skid_bank: round(r.target_std, 6) for r in reports},
                },
            )
        )
        return tuple(checks)

    def plan(
        self,
        frames: Sequence[PermeateFrame],
        cutoff_ts: int,
        policy: str = POLICY_AUTO,
    ) -> CombinePlan:
        """Return the deterministic combine-scope decision and its receipt evidence."""
        if policy not in {
            POLICY_AUTO,
            POLICY_COMBINED,
            POLICY_SEPARATE,
            POLICY_AS_SUBMITTED,
        }:
            raise ValueError(f"Unknown combine policy: {policy!r}")

        members = tuple(sorted({frame.skid_bank for frame in frames}))
        if not frames or not members:
            return CombinePlan(
                policy=policy,
                scope=SCOPE_EMPTY,
                decision=DECISION_EMPTY,
                member_skids=(),
                basis=(
                    BasisCheck(
                        code="no_valid_frames",
                        passed=False,
                        message="no canonical accepted frames; flush placeholders/excluded rows never enter accounting",
                        metrics={"cutoff_ts": cutoff_ts},
                    ),
                ),
                skid_reports=(),
                rationale="No accepted telemetry: formal ledger is left untouched.",
            )

        reports = self.build_skid_reports(frames)
        evidence = self._evidence_checks(reports, cutoff_ts)
        structural_ok = all(check.passed for check in evidence)
        failed_codes = [check.code for check in evidence if not check.passed]

        if policy == POLICY_AS_SUBMITTED:
            return CombinePlan(
                policy=policy,
                scope=SCOPE_COMBINED,
                decision=DECISION_AS_SUBMITTED,
                member_skids=members,
                basis=evidence + (
                    BasisCheck(
                        code="policy_override",
                        passed=True,
                        message="caller policy=as_submitted keeps every skid in the single original lot",
                        metrics={"policy": policy},
                    ),
                ),
                skid_reports=reports,
                rationale="Accounted as one submitted lot per explicit as_submitted policy.",
            )

        if len(members) == 1:
            return CombinePlan(
                policy=policy,
                scope=SCOPE_SINGLE,
                decision=DECISION_SINGLE,
                member_skids=members,
                basis=evidence + (
                    BasisCheck(
                        code="single_skid",
                        passed=True,
                        message=f"only skid '{members[0]}' present; no cross-skid combine decision needed",
                        metrics={"skid_bank": members[0]},
                    ),
                ),
                skid_reports=reports,
                rationale=f"Single skid '{members[0]}' committed as one lot; estimate equals the whole batch.",
            )

        if policy == POLICY_COMBINED:
            return CombinePlan(
                policy=policy,
                scope=SCOPE_COMBINED,
                decision=DECISION_FORCE_COMBINED,
                member_skids=members,
                basis=evidence + (
                    BasisCheck(
                        code="policy_override",
                        passed=structural_ok,
                        message=(
                            "caller policy=combined forces pooled accounting; compatibility metrics "
                            "are retained as audit evidence"
                        ),
                        metrics={"policy": policy, "structural_checks_passed": structural_ok,
                                 "failed_checks": failed_codes},
                    ),
                ),
                skid_reports=reports,
                rationale=(
                    "Forced combined scope by policy; evidence="
                    + ("all compatibility checks passed" if structural_ok else f"failed={failed_codes}")
                    + "."
                ),
            )

        if policy == POLICY_SEPARATE:
            return CombinePlan(
                policy=policy,
                scope=SCOPE_SEPARATE,
                decision=DECISION_FORCE_SEPARATE,
                member_skids=members,
                basis=evidence + (
                    BasisCheck(
                        code="policy_override",
                        passed=True,
                        message="caller policy=separate accounts every skid as its own formal lot",
                        metrics={"policy": policy},
                    ),
                ),
                skid_reports=reports,
                rationale=f"Forced separate scope for skids {list(members)}; each estimate is skid-local.",
            )

        # POLICY_AUTO: the system owns the scope decision from the evidence.
        if structural_ok:
            return CombinePlan(
                policy=policy,
                scope=SCOPE_COMBINED,
                decision=DECISION_COMBINED,
                member_skids=members,
                basis=evidence,
                skid_reports=reports,
                rationale=(
                    f"System combined {len(members)} skids {list(members)}: all "
                    f"{len(evidence)} scope checks passed (sample coverage, CIP window, "
                    "feature/target regime compatibility, variance balance)."
                ),
            )

        return CombinePlan(
            policy=policy,
            scope=SCOPE_SEPARATE,
            decision=DECISION_SEPARATE,
            member_skids=members,
            basis=evidence,
            skid_reports=reports,
            rationale=(
                f"System split skids {list(members)} into separate formal lots because "
                f"compatibility checks failed: {failed_codes}. The dilute-skid estimate is "
                "computed from its own canonical frames instead of being pulled by the "
                "concentrate skid's regime."
            ),
        )
