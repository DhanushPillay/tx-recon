"""Read-only HTTP workspace for the reconciliation investigator agent.

Loopback only. GET endpoints back the operator workspace; there is no write
endpoint, no proposal approval and no path into the money tables.
"""

from __future__ import annotations

import json
import logging
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

from src.agent.investigator import investigate_case
from src.agent.llm import LlmConfig, investigate_with_composer
from src.agent.models import CaseListResponse, CaseSummary, WorkspaceSummary
from src.agent.prioritize import prioritize
from src.agent.shadow_er import DEFAULT_THRESHOLD_BPS, shadow_proposals
from src.agent.snapshot import Snapshot, load_snapshot
from src.agent.tools import ReconTools
from src.common.schemas import MATCHED

logger = logging.getLogger(__name__)

_STATIC_DIR = Path(__file__).resolve().parent / "workspace"
_STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
}
_CSP = (
    "default-src 'self'; style-src 'self'; script-src 'self'; "
    "img-src 'self' data:; connect-src 'self'; base-uri 'none'; "
    "frame-ancestors 'none'; form-action 'none'"
)


def workspace_summary(tools: ReconTools) -> WorkspaceSummary:
    counts = tools.status_counts()
    total = sum(counts.values())
    matched = counts.get(MATCHED, 0)
    return WorkspaceSummary(
        snapshot=tools.snapshot.meta,
        status_counts=counts,
        total=total,
        matched=matched,
        open_count=total - matched,
    )


def case_list(tools: ReconTools, status_filter: str) -> CaseListResponse:
    cases: list[CaseSummary] = tools.list_cases(status_filter)
    return CaseListResponse(
        snapshot=tools.snapshot.meta,
        filter=status_filter,
        count=len(cases),
        cases=cases,
    )


class AgentHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        address: tuple[str, int],
        tools: ReconTools,
        static_dir: Path,
        llm_config: LlmConfig | None = None,
    ):
        self.tools = tools
        self.static_dir = static_dir
        self.llm_config = llm_config
        super().__init__(address, WorkspaceHandler)


class WorkspaceHandler(BaseHTTPRequestHandler):
    server: AgentHTTPServer
    server_version = "tx-recon-agent/0.1"

    def log_message(self, format: str, *args) -> None:
        logger.info("%s - %s", self.address_string(), format % args)

    def _send_bytes(
        self,
        status: HTTPStatus,
        body: bytes,
        content_type: str,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Cache-Control", "no-store")
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, status: HTTPStatus, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._send_bytes(status, body, "application/json; charset=utf-8")

    def _error(self, status: HTTPStatus, message: str) -> None:
        self._send_json(status, {"error": message})

    def _serve_static(self, path: str) -> bool:
        entry = _STATIC_FILES.get(path)
        if entry is None:
            return False
        filename, content_type = entry
        target = (self.server.static_dir / filename).resolve()
        if target.parent != self.server.static_dir.resolve() or not target.is_file():
            self._error(HTTPStatus.NOT_FOUND, "static asset missing")
            return True
        headers = {"Content-Security-Policy": _CSP} if filename.endswith(".html") else None
        self._send_bytes(HTTPStatus.OK, target.read_bytes(), content_type, headers)
        return True

    def do_GET(self) -> None:
        try:
            parsed = urlsplit(self.path)
            path = parsed.path
            if self._serve_static(path):
                return
            if path == "/favicon.ico":
                self._send_bytes(HTTPStatus.NO_CONTENT, b"", "image/x-icon")
                return
            if path == "/api/summary":
                self._send_json(
                    HTTPStatus.OK, workspace_summary(self.server.tools).model_dump(mode="json")
                )
                return
            if path == "/api/cases":
                query = parse_qs(parsed.query, keep_blank_values=True)
                raw_status = query.get("status", ["OPEN"])[0].strip().upper()
                status_filter = raw_status or "OPEN"
                try:
                    listing = case_list(self.server.tools, status_filter)
                except ValueError as exc:
                    self._error(HTTPStatus.BAD_REQUEST, str(exc))
                    return
                self._send_json(HTTPStatus.OK, listing.model_dump(mode="json"))
                return
            if path == "/api/priority":
                query = parse_qs(parsed.query, keep_blank_values=True)
                raw_status = query.get("status", ["OPEN"])[0].strip().upper()
                status_filter = raw_status or "OPEN"
                raw_limit = query.get("limit", [""])[0].strip()
                try:
                    limit = int(raw_limit) if raw_limit else None
                    queue = prioritize(self.server.tools, status_filter=status_filter, limit=limit)
                except ValueError as exc:
                    self._error(HTTPStatus.BAD_REQUEST, str(exc))
                    return
                self._send_json(HTTPStatus.OK, queue.model_dump(mode="json"))
                return
            if path == "/api/shadow":
                query = parse_qs(parsed.query, keep_blank_values=True)
                raw_threshold = query.get("threshold_bps", [""])[0].strip()
                raw_limit = query.get("limit", [""])[0].strip()
                try:
                    threshold = int(raw_threshold) if raw_threshold else DEFAULT_THRESHOLD_BPS
                    limit = int(raw_limit) if raw_limit else 25
                    shadow = shadow_proposals(
                        self.server.tools, threshold_bps=threshold, limit=limit
                    )
                except ValueError as exc:
                    self._error(HTTPStatus.BAD_REQUEST, str(exc))
                    return
                self._send_json(HTTPStatus.OK, shadow.model_dump(mode="json"))
                return
            if path.startswith("/api/cases/"):
                txn_id = unquote(path[len("/api/cases/") :])
                if not txn_id or "/" in txn_id:
                    self._error(HTTPStatus.BAD_REQUEST, "transaction id is required")
                    return
                try:
                    if self.server.llm_config is None:
                        investigation = investigate_case(self.server.tools, txn_id)
                    else:
                        investigation = investigate_with_composer(
                            self.server.tools, txn_id, config=self.server.llm_config
                        ).investigation
                except KeyError:
                    self._error(HTTPStatus.NOT_FOUND, f"unknown transaction: {txn_id}")
                    return
                self._send_json(
                    HTTPStatus.OK,
                    investigation.model_dump(mode="json"),
                )
                return
            self._error(HTTPStatus.NOT_FOUND, "not found")
        except BrokenPipeError:
            return
        except Exception:
            logger.exception("workspace request failed: %s %s", self.command, self.path)
            try:
                self._error(HTTPStatus.INTERNAL_SERVER_ERROR, "internal error")
            except BrokenPipeError:
                return

    def _method_not_allowed(self) -> None:
        # Drain a bounded request body before closing so Windows clients do not
        # race a TCP reset against the 405 response.
        try:
            length = int(self.headers.get("Content-Length") or "0")
        except ValueError:
            length = 0
        if 0 < length <= 65536:
            self.rfile.read(length)
        self._send_bytes(
            HTTPStatus.METHOD_NOT_ALLOWED,
            json.dumps({"error": "read-only workspace: only GET is allowed"}).encode("utf-8"),
            "application/json; charset=utf-8",
            {"Allow": "GET"},
        )

    do_POST = _method_not_allowed
    do_PUT = _method_not_allowed
    do_PATCH = _method_not_allowed
    do_DELETE = _method_not_allowed
    do_HEAD = _method_not_allowed
    do_OPTIONS = _method_not_allowed


def make_server(
    data_path: str | Path | None = None,
    *,
    port: int = 8765,
    snapshot: Snapshot | None = None,
    llm_config: LlmConfig | None = None,
) -> AgentHTTPServer:
    """Bind a loopback-only server over a pinned snapshot.

    Defaults to the hand-labelled fixture so a local demo shows every status
    family. Pass a console seed JSON or fixture YAML path to inspect another
    snapshot.
    """
    if snapshot is None:
        source = (
            Path(data_path)
            if data_path is not None
            else Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "recon_cases.yaml"
        )
        snapshot = load_snapshot(source)
    tools = ReconTools(snapshot)
    return AgentHTTPServer(("127.0.0.1", port), tools, _STATIC_DIR, llm_config=llm_config)
