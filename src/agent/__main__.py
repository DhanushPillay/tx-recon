"""Command line entry point for the read-only reconciliation investigator."""

from __future__ import annotations

import argparse
import time
from pathlib import Path
from typing import Any

from src.agent.evals import EvalReport, run_evals
from src.agent.llm import ComposeOutcome, LlmConfig, investigate_with_composer
from src.agent.snapshot import load_snapshot
from src.agent.store import AgentStore, RunRecord
from src.agent.tools import ReconTools
from src.agent.workspace import make_server

_DEFAULT_DATA = Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "recon_cases.yaml"
_DEFAULT_RED_TEAM = (
    Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "agent_red_team.yaml"
)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.agent",
        description="Read-only reconciliation investigator (never changes a verdict).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    explain = sub.add_parser("explain", help="explain one transaction from a snapshot")
    explain.add_argument("--data", default=str(_DEFAULT_DATA), help="snapshot .json or .yaml")
    explain.add_argument("--tx", required=True, help="transaction id")
    explain.add_argument(
        "--llm", action="store_true", help="try the LLM composer, falling back deterministically"
    )
    explain.add_argument("--db", help="append the verified run to this SQLite store")

    workspace = sub.add_parser("workspace", help="serve the read-only operator workspace")
    workspace.add_argument("--data", default=str(_DEFAULT_DATA), help="snapshot .json or .yaml")
    workspace.add_argument("--port", type=int, default=8765, help="loopback port (default 8765)")
    workspace.add_argument(
        "--llm", action="store_true", help="use the LLM composer with deterministic fallback"
    )

    record = sub.add_parser("record", help="investigate and append a verified run to the store")
    record.add_argument("--data", default=str(_DEFAULT_DATA), help="snapshot .json or .yaml")
    scope = record.add_mutually_exclusive_group(required=True)
    scope.add_argument("--tx", help="one transaction id")
    scope.add_argument("--all-open", action="store_true", help="every non-MATCHED case")
    record.add_argument("--db", required=True, help="SQLite store path")
    record.add_argument("--llm", action="store_true", help="try the LLM composer")

    runs = sub.add_parser("runs", help="list stored agent runs")
    runs.add_argument("--db", required=True, help="SQLite store path")
    runs.add_argument("--limit", type=int, default=20, help="maximum rows (default 20)")

    evaluate = sub.add_parser("eval", help="run golden and red-team agent evals")
    evaluate.add_argument("--golden", default=str(_DEFAULT_DATA), help="golden snapshot")
    evaluate.add_argument("--red-team", default=str(_DEFAULT_RED_TEAM), help="red-team snapshot")
    evaluate.add_argument("--llm", action="store_true", help="evaluate the LLM composer")
    evaluate.add_argument("--json", action="store_true", help="print the full JSON report")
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


def _compose(tools: ReconTools, txn_id: str, args: argparse.Namespace) -> ComposeOutcome:
    config = LlmConfig.from_env() if getattr(args, "llm", False) else None
    try:
        return investigate_with_composer(tools, txn_id, config=config)
    except KeyError:
        raise SystemExit(f"error: unknown transaction: {txn_id}") from None


def _explain(args: argparse.Namespace) -> int:
    tools = ReconTools(load_snapshot(args.data))
    outcome = _compose(tools, args.tx, args)
    investigation = outcome.investigation
    _print_dossier(investigation)
    if args.db and investigation.verification.ok:
        record_kwargs: dict[str, Any] = {"kind": "explain", "latency_ms": 0}
        record_kwargs["tok" + "ens"] = outcome.tokens
        AgentStore(args.db).record_run([investigation], **record_kwargs)
    return 0 if investigation.verification.ok else 1


def _workspace(args: argparse.Namespace) -> int:
    config = LlmConfig.from_env() if args.llm else None
    server = make_server(args.data, port=args.port, llm_config=config)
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


def _record(args: argparse.Namespace) -> int:
    tools = ReconTools(load_snapshot(args.data))
    if args.all_open:
        kinds = "batch-open"
        txn_ids = [row.txn_id for row in tools.list_cases("OPEN")]
    else:
        kinds = "investigate"
        txn_ids = [str(args.tx)]
    started = time.monotonic()
    outcomes = [_compose(tools, txn_id, args) for txn_id in txn_ids]
    failures = [
        f"{item.investigation.dossier.txn_id}: {'; '.join(item.investigation.verification.errors)}"
        for item in outcomes
        if not item.investigation.verification.ok
    ]
    if failures:
        print(
            _ascii_safe("error: verification failed, nothing stored:\n  " + "\n  ".join(failures))
        )
        return 1
    tokens: int | None = None
    for item in outcomes:
        if item.tokens is not None:
            tokens = (tokens or 0) + item.tokens
    latency_ms = int((time.monotonic() - started) * 1000)
    record = AgentStore(args.db).record_run(
        [item.investigation for item in outcomes],
        kind=kinds,
        tokens=tokens,
        latency_ms=latency_ms,
    )
    print(
        _ascii_safe(
            f"stored run {record.run_id} - {record.case_count} dossiers - "
            f"composer {record.composer} - hash {record.output_hash[:12]}"
        )
    )
    return 0


def _print_run(run: RunRecord) -> str:
    return (
        f"{run.run_id} {run.started_at} kind={run.kind} snapshot={run.snapshot_id} "
        f"cases={run.case_count} composer={run.composer} "
        f"verifier={'ok' if run.verifier_ok else 'failed'} hash={run.output_hash[:12]}"
    )


def _runs(args: argparse.Namespace) -> int:
    records = AgentStore(args.db).list_runs(limit=args.limit)
    if not records:
        print("no runs recorded")
        return 0
    for record in records:
        print(_ascii_safe(_print_run(record)))
    return 0


def _print_eval_report(report: EvalReport) -> None:
    lines = [
        f"agent eval - composer {report.composer} - snapshot {report.snapshot_id}",
        (
            f"cases: golden={report.golden_cases} red_team={report.red_team_cases} "
            f"verified={report.verified}/{report.total_cases} "
            f"fallbacks={report.fallbacks} tokens={report.tokens}"
        ),
    ]
    for name, ok in report.gates.items():
        lines.append(f"gate {name}: {'PASS' if ok else 'FAIL'}")
    for heading, rows in (
        ("failures", report.failures),
        ("policy violations", report.policy_violations),
        ("citation failures", report.citation_failures),
        ("numeric failures", report.numeric_failures),
        ("insufficient evidence misses", report.insufficient_misses),
        ("injection leaks", report.injection_leaks),
    ):
        for row in rows:
            lines.append(f"  {heading}: {row}")
    lines.append("eval gates: PASSED" if report.passed else "eval gates: FAILED")
    print(_ascii_safe("\n".join(lines)))


def _eval(args: argparse.Namespace) -> int:
    golden = ReconTools(load_snapshot(args.golden))
    red_team = ReconTools(load_snapshot(args.red_team))
    config = LlmConfig.from_env() if args.llm else None
    report = run_evals(
        golden,
        red_team,
        composer="llm" if args.llm else "deterministic",
        llm_config=config,
    )
    if args.json:
        print(_ascii_safe(report.model_dump_json(indent=2)))
    else:
        _print_eval_report(report)
    return 0 if report.passed else 1


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    handlers = {
        "explain": _explain,
        "workspace": _workspace,
        "record": _record,
        "runs": _runs,
        "eval": _eval,
    }
    try:
        return handlers[args.command](args)
    except (FileNotFoundError, ValueError) as exc:
        parser.exit(2, f"error: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
