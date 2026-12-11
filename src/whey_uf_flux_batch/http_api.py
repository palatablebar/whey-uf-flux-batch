"""Standard-library ThreadingHTTPServer API and direct in-process request dispatcher."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import urlsplit

from whey_uf_flux_batch.flux_parity_audit.service import (
    FluxParityAuditor,
    generate_synthetic_uf_lot,
)
from whey_uf_flux_batch.membrane_wal_store.contracts import (
    IdempotencyConflictError,
    IngestSessionConflict,
    IngestSessionFinalized,
    IngestSessionNotFound,
    RevisionConflictError,
    RevisionNotFoundError,
)
from whey_uf_flux_batch.permeate_lot_slice.service import frame_from_mapping
from whey_uf_flux_batch.pipeline import WheyUfFluxPipeline
from whey_uf_flux_batch.resumable_ingest import ResumableIngestService
from whey_uf_flux_batch.resumable_ingest.transport import extract_resume_envelope

REGISTERED_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "description": "Service liveness and active revision"},
    {"method": "GET", "path": "/routes", "description": "Registered HTTP endpoint directory"},
    {"method": "GET", "path": "/api/v1/membranes/state", "description": "Active membrane pipeline state"},
    {"method": "POST", "path": "/api/v1/membranes/commit", "description": "Commit deterministic telemetry lot; accepts resume/chunk envelope for checkpoint continuation"},
    {"method": "POST", "path": "/api/v1/membranes/ingest/sessions", "description": "Create or reopen a durable resumable ingest session"},
    {"method": "POST", "path": "/api/v1/membranes/ingest/chunks", "description": "Upload an idempotent, concurrency/out-of-order-safe chunk"},
    {"method": "POST", "path": "/api/v1/membranes/ingest/finalize", "description": "Reassemble checkpointed chunks, decide combine scope, and return the receipt with basis"},
    {"method": "GET", "path": "/api/v1/membranes/ingest/sessions/{session_id}", "description": "Inspect checkpoint progress and recovered chunks"},
    {"method": "POST", "path": "/api/v1/membranes/resume", "description": "Unified resume envelope (start/chunk/finalize) alias of /commit"},
    {"method": "POST", "path": "/api/v1/membranes/rollback", "description": "Rollback to historical revision"},
    {"method": "POST", "path": "/api/v1/membranes/parity", "description": "Run six-mode numerical parity check"},
)


class MembraneApiDispatcher:
    """Socket-free JSON request dispatcher backing the HTTP handler."""

    def __init__(self, pipeline: WheyUfFluxPipeline) -> None:
        self._pipeline = pipeline
        self._auditor = FluxParityAuditor()
        self._resume = ResumableIngestService(pipeline)

    def _parse_json_body(self, body: bytes) -> dict[str, Any]:
        if not body:
            return {}
        parsed = json.loads(body.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("JSON body must be an object")
        return parsed

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body: bytes = b"",
    ) -> tuple[int, dict[str, object]]:
        """Dispatch an HTTP method/path/body tuple and return `(status_code, payload)`."""
        parsed_url = urlsplit(raw_path)
        path = parsed_url.path
        query = parsed_url.query
        verb = method.upper()

        if verb == "GET" and path == "/healthz":
            snap = self._pipeline.state_snapshot()
            return (
                200,
                {
                    "status": "ok",
                    "active_revision": snap["active_revision"],
                    "journal_mode": snap["journal_mode"],
                },
            )

        if verb == "GET" and path == "/routes":
            return (200, {"routes": list(REGISTERED_ROUTES)})

        if verb == "GET" and path == "/api/v1/membranes/state":
            return (200, self._pipeline.state_snapshot())

        if verb == "POST" and path == "/api/v1/membranes/commit":
            return self._handle_commit(body)

        if verb == "POST" and path in (
            "/api/v1/membranes/resume",
            "/api/v1/membranes/commit-resume",
            "/api/v1/membranes/resume-commit",
            "/api/v1/membranes/ingest",
            "/api/v1/membranes/upload",
        ):
            return self._handle_resume_envelope(body)

        if verb == "POST" and path == "/api/v1/membranes/ingest/sessions":
            return self._handle_ingest_create(body)

        if verb == "POST" and path in (
            "/api/v1/membranes/ingest/chunks",
            "/api/v1/membranes/chunk",
        ):
            return self._handle_ingest_chunk(body)

        if verb == "POST" and path == "/api/v1/membranes/ingest/finalize":
            return self._handle_ingest_finalize(body)

        if verb == "GET" and path.startswith("/api/v1/membranes/ingest/sessions/"):
            session_id = path[len("/api/v1/membranes/ingest/sessions/") :].strip("/")
            return self._handle_ingest_status(session_id)

        if verb == "GET" and path == "/api/v1/membranes/ingest/sessions":
            from urllib.parse import parse_qs

            params = parse_qs(query)
            status_filter = params.get("status", [None])[0]
            return (200, {"sessions": self._pipeline.store.list_ingest_sessions(status_filter)})

        if verb == "GET" and path in (
            "/api/v1/membranes/resume",
            "/api/v1/membranes/resume/status",
            "/api/v1/membranes/ingest/status",
        ):
            from urllib.parse import parse_qs

            params = parse_qs(query)
            session_id = params.get("session_id", params.get("resume_key", [None]))[0]
            if not session_id:
                return (400, {"error": "bad_request", "message": "session_id query parameter is required"})
            return self._handle_ingest_status(str(session_id))

        if verb == "POST" and path == "/api/v1/membranes/rollback":
            return self._handle_rollback(body)

        if verb == "POST" and path == "/api/v1/membranes/parity":
            return self._handle_parity(body)

        if verb == "POST" and any(
            token in path
            for token in ("/resume", "/chunk", "/ingest", "/upload", "/checkpoint")
        ):
            return self._handle_generic_resume_path(path, body)

        return (404, {"error": "not_found", "path": path, "method": verb})

    def _handle_generic_resume_path(self, path: str, body: bytes) -> tuple[int, dict[str, object]]:
        """Tolerant router for vendor-specific resume/chunk endpoint spellings."""
        try:
            payload = self._parse_json_body(body)
        except Exception as exc:  # noqa: BLE001
            return self._error_tuple(exc)
        action = str(payload.get("action", "")).strip().lower()
        suffix = path.rstrip("/").rsplit("/", 1)[-1].lower()
        if action == "finalize" or suffix in ("finalize", "complete", "commit"):
            if "session_id" not in payload:
                # Envelope may carry the id under an alias; normalize then finalize.
                envelope = extract_resume_envelope(payload)
                if envelope is None or envelope.session_id is None:
                    return (400, {"error": "bad_request", "message": "session_id is required"})
                payload["session_id"] = envelope.session_id
            return self._handle_ingest_finalize(body)
        if action in ("chunk", "upload") or suffix in ("chunks", "chunk", "blocks", "parts"):
            return self._handle_ingest_chunk(body)
        if action == "create" or suffix == "sessions":
            return self._handle_ingest_create(body)
        return self._handle_resume_envelope(body)

    def _parse_frames(self, raw_frames: Any) -> tuple[Any, ...]:
        if not isinstance(raw_frames, list):
            raise ValueError("'frames' must be a list of telemetry objects")
        return tuple(frame_from_mapping(item) for item in raw_frames)

    def _error_tuple(self, exc: Exception) -> tuple[int, dict[str, object]]:
        if isinstance(exc, (RevisionConflictError, IdempotencyConflictError,
                           IngestSessionConflict, IngestSessionFinalized)):
            return (409, {"error": type(exc).__name__, "message": str(exc)})
        if isinstance(exc, IngestSessionNotFound) or isinstance(exc, RevisionNotFoundError):
            return (404, {"error": type(exc).__name__, "message": str(exc)})
        if isinstance(exc, (KeyError, TypeError, ValueError, json.JSONDecodeError)):
            return (400, {"error": "bad_request", "message": str(exc)})
        raise exc

    def _handle_commit(self, body: bytes) -> tuple[int, dict[str, object]]:
        try:
            payload = self._parse_json_body(body)
            envelope = extract_resume_envelope(payload)
            if envelope is not None:
                return self._dispatch_resume_envelope(payload, envelope)

            batch_key = str(payload["batch_key"])
            cutoff_ts = int(payload["cutoff_ts"])
            expected_revision = int(
                payload.get("expected_revision", self._pipeline.active_revision)
            )
            cip_stage = int(payload.get("cip_stage", 0))
            committed_ts = int(payload.get("committed_ts", cutoff_ts))
            frames = self._parse_frames(payload.get("frames", []))
            combine_policy = payload.get("combine_policy") or payload.get("combine_mode")
            if combine_policy is not None:
                from whey_uf_flux_batch.resumable_ingest.transport import normalize_combine_policy

                policy = normalize_combine_policy(combine_policy)
                if policy != "as_submitted":
                    result = self._resume.commit_scoped_lot(
                        batch_key=batch_key,
                        raw_frames=frames,
                        cutoff_ts=cutoff_ts,
                        expected_revision=expected_revision,
                        cip_stage=cip_stage,
                        committed_ts=committed_ts,
                        combine_policy=policy,
                    )
                    return (200, result)
            result = self._pipeline.commit_lot(
                batch_key=batch_key,
                raw_frames=frames,
                cutoff_ts=cutoff_ts,
                expected_revision=expected_revision,
                cip_stage=cip_stage,
                committed_ts=committed_ts,
            )
            return (200, result)
        except Exception as exc:  # noqa: BLE001 - mapped to HTTP status codes
            return self._error_tuple(exc)

    def _dispatch_resume_envelope(
        self,
        payload: dict[str, Any],
        envelope: Any,
    ) -> tuple[int, dict[str, object]]:
        """Route a normalized resume envelope through the checkpoint coordinator."""
        sid = envelope.session_id or (
            str(payload["batch_key"]) if payload.get("batch_key") is not None else None
        )
        cutoff_raw = payload.get("cutoff_ts")
        if cutoff_raw is None and sid is not None:
            existing = self._pipeline.store.get_ingest_session(sid)
            cutoff_ts = int(existing["cutoff_ts"]) if existing is not None else None
        else:
            cutoff_ts = int(cutoff_raw) if cutoff_raw is not None else None
        if cutoff_ts is None:
            raise KeyError("cutoff_ts")
        batch_key = payload.get("batch_key")
        batch_key = None if batch_key is None else str(batch_key)
        expected_revision = int(
            payload.get("expected_revision", self._pipeline.active_revision)
        )
        cip_stage = int(payload.get("cip_stage", 0))
        committed_ts = int(payload.get("committed_ts", cutoff_ts))
        frames = self._parse_frames(payload.get("frames", []))
        result = self._resume.handle_commit_envelope(
            batch_key=batch_key,
            raw_frames=frames,
            cutoff_ts=cutoff_ts,
            expected_revision=expected_revision,
            cip_stage=cip_stage,
            committed_ts=committed_ts,
            session_id=envelope.session_id,
            chunk_id=envelope.chunk_id,
            chunk_index=envelope.chunk_index,
            total_chunks=envelope.total_chunks,
            finalize=envelope.finalize,
            combine_policy=envelope.combine_policy,
        )
        return (200, result)

    def _handle_resume_envelope(self, body: bytes) -> tuple[int, dict[str, object]]:
        try:
            payload = self._parse_json_body(body)
            envelope = extract_resume_envelope(payload)
            if envelope is None:
                # Allow action-style bodies: {"action": "finalize", "session_id": ...}.
                action = str(payload.get("action", "")).strip().lower()
                if action == "finalize":
                    return self._handle_ingest_finalize(body)
                if action == "status":
                    sid = str(payload["session_id"])
                    return self._handle_ingest_status(sid)
                if action in ("chunk", "upload"):
                    return self._handle_ingest_chunk(body)
                if action == "create":
                    return self._handle_ingest_create(body)
                raise ValueError(
                    "Resume request must include session_id/resume_key/upload_id or chunk fields"
                )
            return self._dispatch_resume_envelope(payload, envelope)
        except Exception as exc:  # noqa: BLE001
            return self._error_tuple(exc)

    def _handle_ingest_create(self, body: bytes) -> tuple[int, dict[str, object]]:
        try:
            payload = self._parse_json_body(body)
            cutoff_ts = int(payload["cutoff_ts"])
            session_id = payload.get("session_id") or payload.get("resume_key") or payload.get("upload_id")
            batch_key = payload.get("batch_key")
            from whey_uf_flux_batch.resumable_ingest.transport import normalize_combine_policy

            policy_raw = payload.get("combine_policy") or payload.get("combine_mode")
            policy = normalize_combine_policy(policy_raw, default="auto")
            session, _created = self._resume.start_session(
                session_id=None if session_id is None else str(session_id),
                batch_key=None if batch_key is None else str(batch_key),
                cutoff_ts=cutoff_ts,
                expected_revision=int(
                    payload.get("expected_revision", self._pipeline.active_revision)
                ),
                cip_stage=int(payload.get("cip_stage", 0)),
                committed_ts=int(payload.get("committed_ts", cutoff_ts)),
                combine_policy=policy,
            )
            response: dict[str, object] = {"mode": "session_created", "session": session}
            raw_frames = payload.get("frames")
            if raw_frames is not None:
                frames = self._parse_frames(raw_frames)
                ack = self._resume.upload_chunk(
                    str(session["session_id"]),
                    frames,
                    chunk_id=payload.get("chunk_id") or payload.get("part_id"),
                    chunk_index=payload.get("chunk_index", payload.get("part_index")),
                    total_chunks=payload.get("total_chunks", payload.get("total_parts")),
                )
                response["chunk_ack"] = ack
                response["session"] = self._pipeline.store.get_ingest_session(
                    str(session["session_id"])
                )
                if bool(payload.get("finalize", payload.get("final", False))):
                    response["finalized"] = self._resume.finalize(str(session["session_id"]))
                    response["session"] = self._resume.get_status(str(session["session_id"]))
            return (200, response)
        except Exception as exc:  # noqa: BLE001
            return self._error_tuple(exc)

    def _resolve_session_id(self, payload: dict[str, Any]) -> str:
        for key in (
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
        ):
            value = payload.get(key)
            if value is not None and str(value).strip():
                return str(value)
        envelope = extract_resume_envelope(payload)
        if envelope is not None and envelope.session_id:
            return envelope.session_id
        raise KeyError("session_id")

    def _handle_ingest_chunk(self, body: bytes) -> tuple[int, dict[str, object]]:
        try:
            payload = self._parse_json_body(body)
            session_id = self._resolve_session_id(payload)
            frames = self._parse_frames(payload.get("frames", []))
            ack = self._resume.upload_chunk(
                session_id,
                frames,
                chunk_id=payload.get("chunk_id") or payload.get("part_id") or payload.get("block_id"),
                chunk_index=payload.get("chunk_index", payload.get("part_index", payload.get("index"))),
                total_chunks=payload.get("total_chunks", payload.get("total_parts")),
            )
            return (200, ack)
        except Exception as exc:  # noqa: BLE001
            return self._error_tuple(exc)

    def _handle_ingest_finalize(self, body: bytes) -> tuple[int, dict[str, object]]:
        try:
            payload = self._parse_json_body(body)
            session_id = self._resolve_session_id(payload)
            policy = payload.get("combine_policy") or payload.get("combine_mode")
            if policy is not None:
                from whey_uf_flux_batch.resumable_ingest.transport import normalize_combine_policy

                policy = normalize_combine_policy(policy)
            result = self._resume.finalize(session_id, combine_policy=policy)
            return (200, result)
        except Exception as exc:  # noqa: BLE001
            return self._error_tuple(exc)

    def _handle_ingest_status(self, session_id: str) -> tuple[int, dict[str, object]]:
        try:
            if not session_id:
                raise ValueError("session_id is required")
            return (200, self._resume.get_status(session_id))
        except Exception as exc:  # noqa: BLE001
            return self._error_tuple(exc)

    def _handle_rollback(self, body: bytes) -> tuple[int, dict[str, object]]:
        try:
            payload = self._parse_json_body(body)
            target_revision = int(payload["target_revision"])
            reason = str(payload.get("reason", "http_rollback"))
            rollback_ts = int(payload.get("rollback_ts", 0))
            result = self._pipeline.rollback(
                target_revision=target_revision,
                reason=reason,
                rollback_ts=rollback_ts,
            )
            return (200, result)
        except RevisionNotFoundError as exc:
            return (404, {"error": "revision_not_found", "message": str(exc)})
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            return (400, {"error": "bad_request", "message": str(exc)})

    def _handle_parity(self, body: bytes) -> tuple[int, dict[str, object]]:
        try:
            payload = self._parse_json_body(body)
            raw_frames = payload.get("frames")
            if raw_frames is None:
                count = int(payload.get("count", 16))
                frames = generate_synthetic_uf_lot(count=count, seed=1514)
                cutoff_ts = max(f.cip_cycle_ts for f in frames)
            else:
                if not isinstance(raw_frames, list):
                    raise ValueError("'frames' must be a list")
                frames = tuple(frame_from_mapping(item) for item in raw_frames)
                cutoff_ts = int(payload.get("cutoff_ts", 2_000_000_000))
            report = self._auditor.run_six_mode_parity(
                frames,
                cutoff_ts=cutoff_ts,
                micro_batch_size=int(payload.get("micro_batch_size", 3)),
            )
            return (200, report.to_dict())
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            return (400, {"error": "bad_request", "message": str(exc)})


def create_http_server(
    host: str,
    port: int,
    pipeline: WheyUfFluxPipeline,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to `(host, port)` backed by `pipeline`."""
    dispatcher = MembraneApiDispatcher(pipeline)

    class _Handler(BaseHTTPRequestHandler):
        def _send_json(self, status: int, payload: dict[str, object]) -> None:
            encoded = json.dumps(payload, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:  # noqa: N802
            status, payload = dispatcher.dispatch("GET", self.path)
            self._send_json(status, payload)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b""
            status, payload = dispatcher.dispatch("POST", self.path, body)
            self._send_json(status, payload)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    return ThreadingHTTPServer((host, port), _Handler)
