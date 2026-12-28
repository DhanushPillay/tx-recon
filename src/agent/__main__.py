"""Command line entry point for the read-only reconciliation investigator."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any

from src.agent.evals import EvalReport, run_evals
from src.agent.iceberg_snapshot import (
    export_fixture_yaml,
    load_iceberg_snapshot,
)
from src.agent.investigator import investigate_case
from src.agent.llm import ComposeOutcome, LlmConfig, investigate_with_composer
from src.agent.prioritize import prioritize
from src.agent.proposals import (
    Proposal,
    draft_proposals,
    l1_enabled,
)
from src.agent.safe_actions import SAFE_ACTIONS, SafeAction, l2_enabled
from src.agent.shadow_er import shadow_proposal_as_proposal, shadow_proposals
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

    priority = sub.add_parser("prioritize", help="rank the review queue deterministically")
    priority.add_argument("--data", default=str(_DEFAULT_DATA), help="snapshot .json or .yaml")
    priority.add_argument("--status", default="OPEN", help="status filter (default OPEN)")
    priority.add_argument("--limit", type=int, help="maximum rows")
    priority.add_argument("--json", action="store_true", help="print JSON")

    shadow = sub.add_parser("shadow", help="shadow entity-resolution proposals (read-only)")
    shadow.add_argument("--data", default=str(_DEFAULT_DATA), help="snapshot .json or .yaml")
    shadow.add_argument("--threshold-bps", type=int, default=7000, help="minimum probability")
    shadow.add_argument("--limit", type=int, default=25, help="maximum proposals")
    shadow.add_argument("--json", action="store_true", help="print JSON")
    shadow.add_argument("--db", help="store the proposal run in this SQLite store")

    propose = sub.add_parser("propose", help="draft L1 routing proposals (feature-flagged)")
    propose.add_argument("--data", default=str(_DEFAULT_DATA), help="snapshot .json or .yaml")
    scope = propose.add_mutually_exclusive_group(required=True)
    scope.add_argument("--tx", help="one transaction id")
    scope.add_argument("--all-open", action="store_true", help="every non-MATCHED case")
    propose.add_argument("--db", required=True, help="SQLite store path")
    propose.add_argument("--llm", action="store_true", help="try the LLM composer")

    proposals = sub.add_parser("proposals", help="list stored L1 proposals")
    proposals.add_argument("--db", required=True, help="SQLite store path")
    proposals.add_argument("--state", help="filter by proposal state")
    proposals.add_argument("--limit", type=int, default=50, help="maximum rows")
    proposals.add_argument("--json", action="store_true", help="print JSON")

    adopt = sub.add_parser("adopt", help="named human maker adopts a DRAFTED proposal")
    adopt.add_argument("--db", required=True, help="SQLite store path")
    adopt.add_argument("--proposal", required=True, help="proposal id")
    adopt.add_argument("--maker", required=True, help="named human maker")
    adopt.add_argument("--data", required=True, help="active snapshot .json or .yaml")

    approve = sub.add_parser("approve", help="different named checker approves an ADOPTED proposal")
    approve.add_argument("--db", required=True, help="SQLite store path")
    approve.add_argument("--proposal", required=True, help="proposal id")
    approve.add_argument("--checker", required=True, help="named human checker")
    approve.add_argument("--data", required=True, help="active snapshot .json or .yaml")

    reject = sub.add_parser("reject", help="named human rejects an open proposal")
    reject.add_argument("--db", required=True, help="SQLite store path")
    reject.add_argument("--proposal", required=True, help="proposal id")
    reject.add_argument("--reviewer", required=True, help="named human reviewer")
    reject.add_argument("--data", help="active snapshot .json or .yaml")

    feedback = sub.add_parser("feedback", help="record append-only operator feedback on a run")
    feedback.add_argument("--db", required=True, help="SQLite store path")
    feedback.add_argument("--run-id", required=True, help="stored run id")
    feedback.add_argument("--user", required=True, help="named human user")
    feedback.add_argument("--verdict", required=True, help="operator verdict label")
    feedback.add_argument(
        "--edited-fields", nargs="*", default=[], help="fields the operator edited"
    )
    feedback.add_argument("--reason", help="free-text reason")
    feedback.add_argument("--json", action="store_true", help="print JSON")

    act = sub.add_parser("act", help="queue an allow-listed L2 safe action (feature-flagged)")
    act.add_argument("--db", required=True, help="SQLite store path")
    act.add_argument("--run-id", required=True, help="stored run id")
    act.add_argument("--tx", required=True, help="transaction id in the run")
    act.add_argument("--action", required=True, choices=sorted(SAFE_ACTIONS))
    act.add_argument("--requested-by", required=True, help="named human requester")
    act.add_argument("--payload", help="JSON object with allow-listed fields")
    act.add_argument("--json", action="store_true", help="print JSON")

    safe_actions = sub.add_parser("safe-actions", help="list queued L2 safe actions")
    safe_actions.add_argument("--db", required=True, help="SQLite store path")
    safe_actions.add_argument("--run-id", help="filter by run id")
    safe_actions.add_argument("--tx", help="filter by transaction id")
    safe_actions.add_argument("--limit", type=int, default=100, help="maximum rows")
    safe_actions.add_argument("--json", action="store_true", help="print JSON")

    iceberg = sub.add_parser(
        "iceberg-export", help="read published Iceberg tables into a fixture snapshot YAML"
    )
    iceberg.add_argument("--webhooks-table", default="nessie.db.webhooks")
    iceberg.add_argument("--settlements-table")
    iceberg.add_argument("--bank-rows-table")
    iceberg.add_argument("--batch-date")
    iceberg.add_argument("--out", required=True, help="output fixture .yaml path")
    return parser


def _ascii_safe(text: str) -> str:
    """Keep CLI output printable on Windows consoles using legacy code pages."""
    cleaned = (
        text.replace("₹", "Rs ")
        .replace("·", "-")
        .replace("\u2011", "-")
        .replace("\u2013", "-")
        .replace("\u2014", "-")
        .replace("\u2018", "'")
        .replace("\u2019", "'")
        .replace("\u201c", '"')
        .replace("\u201d", '"')
    )
    return cleaned.encode("ascii", "ignore").decode("ascii")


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


def _require_l1() -> None:
    if not l1_enabled():
        raise ValueError("L1 proposals are disabled; set TX_AGENT_L1_ENABLED=1 to enable")


def _spark_factory():
    from src.common.config import get_spark_session

    return get_spark_session("AgentIcebergExport")


def _print_proposal(proposal: Proposal) -> str:
    return (
        f"{proposal.proposal_id} tx={proposal.tx_id} state={proposal.state} "
        f"transition={proposal.proposed_transition} maker={proposal.human_maker or '-'} "
        f"checker={proposal.human_checker or '-'}"
    )


def _priority(args: argparse.Namespace) -> int:
    tools = ReconTools(load_snapshot(args.data))
    queue = prioritize(tools, status_filter=args.status.strip().upper(), limit=args.limit)
    if args.json:
        print(_ascii_safe(queue.model_dump_json(indent=2)))
        return 0
    if not queue.cases:
        print("no cases to prioritize")
        return 0
    for row in queue.cases:
        print(
            _ascii_safe(
                f"{row.band} {row.score:>3} {row.txn_id} {row.status} "
                f"confidence={row.confidence or '-'} reasons={'; '.join(row.reasons)}"
            )
        )
    return 0


def _shadow(args: argparse.Namespace) -> int:
    tools = ReconTools(load_snapshot(args.data))
    queue = shadow_proposals(
        tools,
        threshold_bps=args.threshold_bps,
        limit=args.limit,
    )
    if args.db and queue.proposals:
        investigations = [investigate_case(tools, row.txn_id) for row in tools.list_cases("OPEN")]
        failed = [row.dossier.txn_id for row in investigations if not row.verification.ok]
        if failed:
            raise ValueError("verification failed, nothing stored: " + ", ".join(failed))
        store = AgentStore(args.db)
        record = store.record_run(investigations, kind="shadow-er")
        proposals = [
            shadow_proposal_as_proposal(item, run_id=record.run_id, tools=tools)
            for item in queue.proposals
        ]
        store.add_proposals(proposals)
    if args.json:
        print(_ascii_safe(queue.model_dump_json(indent=2)))
        return 0
    if not queue.proposals:
        print(
            f"no shadow proposals above {queue.threshold_bps} bps "
            f"({queue.pairs_scanned} pairs scanned)"
        )
        return 0
    for item in queue.proposals:
        print(
            _ascii_safe(
                f"{item.band} {item.probability_bps} bps {item.webhook_txn_id} -> "
                f"{item.settlement_txn_id}/{item.settlement_row_id} "
                f"features={','.join(item.features)}"
            )
        )
    return 0


def _propose(args: argparse.Namespace) -> int:
    _require_l1()
    tools = ReconTools(load_snapshot(args.data))
    txn_ids = [row.txn_id for row in tools.list_cases("OPEN")] if args.all_open else [str(args.tx)]
    if not txn_ids:
        print("no open cases to propose")
        return 0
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
    store = AgentStore(args.db)
    investigations = [item.investigation for item in outcomes]
    record = store.record_run(
        investigations,
        kind="propose",
        tokens=tokens,
        latency_ms=latency_ms,
    )
    proposals = draft_proposals(investigations, run_id=record.run_id)
    if not proposals:
        print(f"stored run {record.run_id}; no proposals (matched cases need no change)")
        return 0
    store.add_proposals(proposals)
    print(f"stored run {record.run_id} - {len(proposals)} proposal(s)")
    for proposal in proposals:
        print(_ascii_safe(_print_proposal(proposal)))
    return 0


def _proposals(args: argparse.Namespace) -> int:
    rows = AgentStore(args.db).list_proposals(
        state=args.state.strip().upper() if args.state else None,
        limit=args.limit,
    )
    if args.json:
        print(_ascii_safe("[" + ",".join(row.model_dump_json() for row in rows) + "]"))
        return 0
    if not rows:
        print("no proposals recorded")
        return 0
    for proposal in rows:
        print(_ascii_safe(_print_proposal(proposal)))
    return 0


def _active_snapshot_id(path: str) -> str:
    return load_snapshot(path).meta.snapshot_id


def _adopt(args: argparse.Namespace) -> int:
    _require_l1()
    updated = AgentStore(args.db).adopt_proposal(
        args.proposal,
        args.maker,
        active_snapshot_id=_active_snapshot_id(args.data),
    )
    print(_ascii_safe(_print_proposal(updated)))
    return 0


def _approve(args: argparse.Namespace) -> int:
    _require_l1()
    updated = AgentStore(args.db).approve_proposal(
        args.proposal,
        args.checker,
        active_snapshot_id=_active_snapshot_id(args.data),
    )
    print(_ascii_safe(_print_proposal(updated)))
    print("approval recorded in the agent store only; no reconciliation status changed")
    return 0


def _reject(args: argparse.Namespace) -> int:
    _require_l1()
    active = _active_snapshot_id(args.data) if args.data else None
    updated = AgentStore(args.db).reject_proposal(
        args.proposal,
        args.reviewer,
        active_snapshot_id=active,
    )
    print(_ascii_safe(_print_proposal(updated)))
    return 0


def _feedback(args: argparse.Namespace) -> int:
    record = AgentStore(args.db).record_feedback(
        args.run_id,
        args.user,
        args.verdict,
        edited_fields=args.edited_fields,
        reason=args.reason,
    )
    if args.json:
        print(
            _ascii_safe(
                f'{{"feedback_id": {record.feedback_id}, "run_id": "{record.run_id}", '
                f'"verdict": "{record.verdict}"}}'
            )
        )
    else:
        print(f"feedback {record.feedback_id} recorded for run {record.run_id}")
    return 0


def _require_l2() -> None:
    if not l2_enabled():
        raise ValueError("L2 safe actions are disabled; set TX_AGENT_L2_ENABLED=1 to enable")


def _print_safe_action(action: SafeAction) -> str:
    return (
        f"{action.action_id} tx={action.tx_id} action={action.action} "
        f"state={action.state} requested_by={action.requested_by}"
    )


def _act(args: argparse.Namespace) -> int:
    _require_l2()
    payload = None
    if args.payload is not None:
        payload = json.loads(args.payload)
    action = AgentStore(args.db).request_safe_action(
        args.run_id,
        args.tx,
        args.action,
        requested_by=args.requested_by,
        payload=payload,
    )
    if args.json:
        print(_ascii_safe(action.model_dump_json(indent=2)))
        return 0
    print(_ascii_safe(_print_safe_action(action)))
    return 0


def _safe_actions(args: argparse.Namespace) -> int:
    rows = AgentStore(args.db).list_safe_actions(
        run_id=args.run_id,
        tx_id=args.tx,
        limit=args.limit,
    )
    if args.json:
        print(_ascii_safe("[" + ",".join(row.model_dump_json() for row in rows) + "]"))
        return 0
    if not rows:
        print("no safe actions queued")
        return 0
    for action in rows:
        print(_ascii_safe(_print_safe_action(action)))
    return 0


def _iceberg_export(args: argparse.Namespace) -> int:
    spark = _spark_factory()
    snapshot = load_iceberg_snapshot(
        spark,
        webhooks_table=args.webhooks_table,
        settlements_table=args.settlements_table,
        bank_rows_table=args.bank_rows_table,
        batch_date=args.batch_date,
    )
    target = export_fixture_yaml(snapshot, args.out)
    print(
        _ascii_safe(
            f"exported snapshot {snapshot.meta.snapshot_id} ({snapshot.meta.case_count} cases) "
            f"to {target}"
        )
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    handlers = {
        "explain": _explain,
        "workspace": _workspace,
        "record": _record,
        "runs": _runs,
        "eval": _eval,
        "prioritize": _priority,
        "shadow": _shadow,
        "propose": _propose,
        "proposals": _proposals,
        "adopt": _adopt,
        "approve": _approve,
        "reject": _reject,
        "feedback": _feedback,
        "act": _act,
        "safe-actions": _safe_actions,
        "iceberg-export": _iceberg_export,
    }
    try:
        return handlers[args.command](args)
    except (FileNotFoundError, ValueError) as exc:
        parser.exit(2, f"error: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
