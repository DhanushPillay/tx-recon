"""Command line entry point for the read-only reconciliation investigator."""

from __future__ import annotations

import argparse
from pathlib import Path

from src.agent.investigator import investigate_case
from src.agent.snapshot import load_snapshot
from src.agent.tools import ReconTools
from src.agent.workspace import make_server

_DEFAULT_DATA = Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "recon_cases.yaml"


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.agent",
        description="Read-only reconciliation investigator (never changes a verdict).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    explain = sub.add_parser("explain", help="explain one transaction from a snapshot")
    explain.add_argument("--data", default=str(_DEFAULT_DATA), help="snapshot .json or .yaml")
    explain.add_argument("--tx", required=True, help="transaction id")

    workspace = sub.add_parser("workspace", help="serve the read-only operator workspace")
    workspace.add_argument("--data", default=str(_DEFAULT_DATA), help="snapshot .json or .yaml")
    workspace.add_argument("--port", type=int, default=8765, help="loopback port (default 8765)")
    return parser


def _ascii_safe(text: str) -> str:
    """Keep CLI output printable on Windows consoles using legacy code pages."""
    return text.replace("₹", "Rs ").replace("·", "-")


def _print_dossier(investigation) -> None:
    dossier = investigation.dossier
    lines = [
        f"{dossier.txn_id} - {dossier.status_at_snapshot}",
        (
            f"snapshot {dossier.snapshot_id} - source {investigation.snapshot.source} - "
            f"confidence {dossier.confidence} - composer {dossier.composer}"
        ),
        f"root cause: {dossier.root_cause}",
        f"summary: {dossier.summary}",
        "findings:",
    ]
    for finding in dossier.findings:
        refs = ", ".join(finding.evidence_refs)
        lines.append(f"  - {finding.label}: {finding.detail} [{refs}]")
    lines.append(f"next step: {dossier.recommended_next_step}")
    if dossier.unresolved_questions:
        lines.append("unresolved questions:")
        for question in dossier.unresolved_questions:
            lines.append(f"  - {question}")
    if investigation.verification.ok:
        lines.append("verification: PASSED")
    else:
        lines.append("verification: FAILED")
        for error in investigation.verification.errors:
            lines.append(f"  - {error}")
    print(_ascii_safe("\n".join(lines)))


def _explain(args: argparse.Namespace) -> int:
    snapshot = load_snapshot(args.data)
    tools = ReconTools(snapshot)
    try:
        investigation = investigate_case(tools, args.tx)
    except KeyError:
        raise SystemExit(f"error: unknown transaction: {args.tx}") from None
    _print_dossier(investigation)
    return 0 if investigation.verification.ok else 1


def _workspace(args: argparse.Namespace) -> int:
    server = make_server(args.data, port=args.port)
    host, port = server.server_address[:2]
    host_text = host.decode() if isinstance(host, bytes) else str(host)
    print(f"tx-recon investigator workspace: http://{host_text}:{port}/ (read-only)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("stopping workspace", flush=True)
    finally:
        server.server_close()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "explain":
            return _explain(args)
        return _workspace(args)
    except (FileNotFoundError, ValueError) as exc:
        parser.exit(2, f"error: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
