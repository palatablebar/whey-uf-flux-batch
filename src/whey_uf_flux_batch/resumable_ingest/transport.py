"""Tolerant parsing of resumable-upload envelopes inside JSON commit requests."""

from __future__ import annotations

from typing import Any, Mapping

from .contracts import (
    POLICY_AUTO,
    POLICY_AS_SUBMITTED,
    POLICY_COMBINED,
    POLICY_SEPARATE,
    ResumeEnvelope,
    VALID_POLICIES,
)

SESSION_ID_KEYS: tuple[str, ...] = (
    "session_id",
    "resume_session_id",
    "resume_key",
    "upload_id",
    "upload_session_id",
    "checkpoint_key",
    "checkpoint_id",
    "ingest_session_id",
    "ingest_id",
    "transfer_id",
)
CHUNK_ID_KEYS: tuple[str, ...] = ("chunk_id", "part_id", "block_id", "chunk_uuid")
CHUNK_INDEX_KEYS: tuple[str, ...] = (
    "chunk_index",
    "chunk_seq",
    "chunk_sequence",
    "sequence",
    "seq",
    "part_index",
    "part_no",
    "chunk_number",
    "index",
)
TOTAL_CHUNKS_KEYS: tuple[str, ...] = (
    "total_chunks",
    "num_chunks",
    "chunk_count",
    "total_parts",
    "total_blocks",
    "parts_total",
)
FINAL_KEYS: tuple[str, ...] = (
    "final",
    "is_final",
    "last",
    "last_chunk",
    "is_last",
    "final_chunk",
    "finalize",
    "complete",
    "is_complete",
)
POLICY_KEYS: tuple[str, ...] = (
    "combine_policy",
    "combine_mode",
    "combine_scope",
    "scope_policy",
    "combine_decision_policy",
)

_POLICY_ALIASES: dict[str, str] = {
    "auto": POLICY_AUTO,
    "system": POLICY_AUTO,
    "system_decides": POLICY_AUTO,
    "decide": POLICY_AUTO,
    "automatic": POLICY_AUTO,
    "combined": POLICY_COMBINED,
    "combine": POLICY_COMBINED,
    "merge": POLICY_COMBINED,
    "merged": POLICY_COMBINED,
    "always_combine": POLICY_COMBINED,
    "pooled": POLICY_COMBINED,
    "separate": POLICY_SEPARATE,
    "split": POLICY_SEPARATE,
    "per_skid": POLICY_SEPARATE,
    "skid_separate": POLICY_SEPARATE,
    "by_skid": POLICY_SEPARATE,
    "as_submitted": POLICY_AS_SUBMITTED,
    "legacy": POLICY_AS_SUBMITTED,
    "single_batch": POLICY_AS_SUBMITTED,
    "off": POLICY_AS_SUBMITTED,
    "none": POLICY_AS_SUBMITTED,
}


def normalize_combine_policy(raw: Any, default: str = POLICY_AUTO) -> str:
    """Normalize a client combine preference to one of the canonical policies."""
    if raw is None:
        return default
    if isinstance(raw, bool):
        # `combine: true` asks the system to own the scope decision.
        return POLICY_AUTO if raw else POLICY_AS_SUBMITTED
    text = str(raw).strip().lower().replace("-", "_").replace(" ", "_")
    if text in VALID_POLICIES:
        return text
    mapped = _POLICY_ALIASES.get(text)
    if mapped is not None:
        return mapped
    raise ValueError(f"Unknown combine policy: {raw!r}")


def _first_present(payload: Mapping[str, Any], keys: tuple[str, ...]) -> tuple[Any, str | None]:
    for key in keys:
        if key in payload and payload[key] is not None:
            return payload[key], key
    return None, None


def _as_optional_int(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    return int(raw)


def extract_resume_envelope(payload: Mapping[str, Any]) -> ResumeEnvelope | None:
    """Return a normalized resume envelope when the request carries chunk/session markers.

    Supports a nested `resume`/`upload`/`ingest` object whose fields are merged
    with the top-level request so both flat and nested wire shapes work.
    """
    merged: dict[str, Any] = dict(payload)
    nested = payload.get("resume") or payload.get("upload") or payload.get("ingest")
    if isinstance(nested, Mapping):
        for key, value in nested.items():
            merged.setdefault(str(key), value)

    session_id_raw, _ = _first_present(merged, SESSION_ID_KEYS)
    chunk_id_raw, _ = _first_present(merged, CHUNK_ID_KEYS)
    chunk_index_raw, _ = _first_present(merged, CHUNK_INDEX_KEYS)
    total_raw, _ = _first_present(merged, TOTAL_CHUNKS_KEYS)
    final_raw, _ = _first_present(merged, FINAL_KEYS)
    policy_raw, _ = _first_present(merged, POLICY_KEYS)

    finalize = bool(final_raw) if final_raw is not None else False
    has_marker = (
        session_id_raw is not None
        or chunk_id_raw is not None
        or chunk_index_raw is not None
        or total_raw is not None
        or finalize
        or isinstance(nested, Mapping)
    )
    if not has_marker:
        return None

    policy = normalize_combine_policy(policy_raw, default=POLICY_AUTO) if policy_raw is not None else None
    return ResumeEnvelope(
        session_id=None if session_id_raw is None else str(session_id_raw),
        chunk_id=None if chunk_id_raw is None else str(chunk_id_raw),
        chunk_index=_as_optional_int(chunk_index_raw),
        total_chunks=_as_optional_int(total_raw),
        finalize=finalize,
        combine_policy=policy,
        is_resume=True,
    )
