"""Deterministic baseline investigator that composes a case dossier.

This is the agent's safe fallback and evaluation baseline: it derives prose
only from tool outputs and never performs arithmetic on money. All amounts are
formatted from integers already present in the case context, so the verifier
can confirm every figure against a tool result.

A future LLM composer replaces this function behind the same verifier gate.
"""

from __future__ import annotations

from src.agent.models import AgentDossier, CaseInvestigation, Confidence, Finding
from src.agent.safety import safe_prose
from src.agent.tools import CaseContext, ReconTools
from src.agent.verifier import verify_dossier
from src.common.schemas import (
    EXCEPTION_CURRENCY_MISMATCH,
    EXCEPTION_DUPLICATE_SETTLEMENT,
    EXCEPTION_DUPLICATE_WEBHOOK,
    EXCEPTION_FEE_MISMATCH,
    EXCEPTION_INVALID,
    EXCEPTION_LATE_UNRESOLVED,
    EXCEPTION_MISSING_BANK_STATEMENT,
    EXCEPTION_MISSING_WEBHOOK,
    EXCEPTION_REVERSAL,
    MATCHED,
    PENDING_RECONCILIATION,
)


def fmt_money(paise: int) -> str:
    """Format integer paise as rupee text, keeping the sign after the symbol.

    ``₹-500.00`` is intentional: the verifier's currency pattern picks up the
    sign and maps the token back to -50000 paise.
    """
    prefix = "₹-" if paise < 0 else "₹"
    whole, frac = divmod(abs(paise), 100)
    return f"{prefix}{whole:,}.{frac:02d}"


def _declared_currencies(context: CaseContext) -> tuple[str | None, list[str]]:
    case = context.case
    webhook_currency = case.webhook.currency if case.webhook else None
    settlement_currencies = sorted(
        {row.currency for row in case.settlements if row.currency is not None}
    )
    return webhook_currency, settlement_currencies


def _settlement_currency_text(settlement_currencies: list[str], context: CaseContext) -> str:
    if context.folded and context.folded.currency:
        return safe_prose(context.folded.currency, limit=32)
    if settlement_currencies:
        return "/".join(safe_prose(code, limit=32) for code in settlement_currencies)
    if context.case.settlements:
        return "NULL"
    return "absent"


def _build_findings(context: CaseContext) -> list[Finding]:
    case = context.case
    meta = context.snapshot
    findings: list[Finding] = [
        Finding(
            label="Published status",
            detail=(
                f"Snapshot {meta.snapshot_id} records status {case.status} for "
                f"{case.txn_id}; batch date {safe_prose(meta.batch_date, fallback='not set', limit=32)}."
            ),
            evidence_refs=[f"snapshot:{case.txn_id}"],
        )
    ]
    if case.webhook is not None:
        row = case.webhook
        amount = (
            "amount unknown"
            if row.amount_paise is None
            else f"amount {fmt_money(row.amount_paise)}"
        )
        findings.append(
            Finding(
                label="Gateway webhook",
                detail=(
                    f"{amount}; date {safe_prose(row.date, limit=32)}; "
                    f"instrument {safe_prose(row.instrument_type, limit=48)}; "
                    f"merchant {safe_prose(row.merchant_id, limit=64)}; "
                    f"currency {safe_prose(row.currency, fallback='NULL', limit=24)}."
                ),
                evidence_refs=[f"webhook:{case.txn_id}"],
                amount_paise=row.amount_paise,
            )
        )
    if case.settlements and context.folded is not None:
        folded = context.folded
        findings.append(
            Finding(
                label="Settlement fold",
                detail=(
                    f"Settled total {fmt_money(folded.total_paise)} across "
                    f"{folded.row_count} rows ({folded.collapsed_count} collapsed "
                    f"redeliveries, {folded.distinct_count} distinct); "
                    f"effective date {safe_prose(folded.effective_date, fallback='none', limit=32)}; "
                    f"instrument {safe_prose(folded.instrument_type, limit=48)}; "
                    f"merchant {safe_prose(folded.merchant_id, limit=64)}; "
                    f"currency {safe_prose(folded.currency, fallback='NULL', limit=24)}."
                ),
                evidence_refs=[
                    f"settlement:{index}:{row.row_id}" for index, row in enumerate(case.settlements)
                ],
                amount_paise=folded.total_paise,
            )
        )
    for index, row in enumerate(case.bank_rows):
        amount = "amount unknown" if row.amount_paise is None else fmt_money(row.amount_paise)
        findings.append(
            Finding(
                label=f"Bank statement row {index + 1}",
                detail=(
                    f"date {safe_prose(row.date, limit=32)}; amount {amount}; "
                    f"note {safe_prose(row.note, fallback='none', limit=120)}."
                ),
                evidence_refs=[f"bank:{index}:{row.row_id}"],
                amount_paise=row.amount_paise,
            )
        )
    quote = context.fee_quote
    if quote is not None:
        findings.append(
            Finding(
                label="Fee quote",
                detail=(
                    f"FeeEngine card {quote.rate_version} applies {quote.rate_bps} bps to "
                    f"gross {fmt_money(quote.gross_paise)}: MDR fee "
                    f"{fmt_money(quote.fee_before_gst_paise)} plus GST "
                    f"{fmt_money(quote.gst_paise)} gives total fee "
                    f"{fmt_money(quote.fee_paise)} and expected net "
                    f"{fmt_money(quote.net_paise)}; tolerance "
                    f"{fmt_money(quote.tolerance_paise)}; date used "
                    f"{safe_prose(quote.date_used, fallback='none', limit=32)} ({quote.date_source})."
                ),
                evidence_refs=[f"fee:{case.txn_id}"],
                amount_paise=quote.net_paise,
            )
        )
    if quote is not None and context.folded is not None:
        variance = context.variance_paise if context.variance_paise is not None else 0
        magnitude = abs(variance)
        if context.within_tolerance:
            if variance == 0:
                diff = "an exact match"
            else:
                diff = (
                    f"a difference of {fmt_money(magnitude)} inside tolerance "
                    f"{fmt_money(quote.tolerance_paise)}"
                )
            detail = (
                f"Expected net {fmt_money(quote.net_paise)} vs settled "
                f"{fmt_money(context.folded.total_paise)}: {diff}."
            )
        else:
            direction = "short" if variance > 0 else "over"
            detail = (
                f"Expected net {fmt_money(quote.net_paise)} vs settled "
                f"{fmt_money(context.folded.total_paise)}: {direction} by "
                f"{fmt_money(magnitude)} (variance {fmt_money(variance)}), beyond "
                f"tolerance {fmt_money(quote.tolerance_paise)}."
            )
        findings.append(
            Finding(
                label="Fee variance",
                detail=detail,
                evidence_refs=[f"fee:{case.txn_id}"]
                + [f"settlement:{i}:{row.row_id}" for i, row in enumerate(case.settlements)],
                amount_paise=variance,
            )
        )
    return findings


def _unresolved_questions(
    context: CaseContext,
    *,
    currency_conflict: bool,
    null_currency: bool,
) -> list[str]:
    case = context.case
    quote = context.fee_quote
    folded = context.folded
    questions: list[str] = []
    if case.webhook is None:
        questions.append(
            "Gateway webhook leg is absent from this snapshot; gross amount and fee "
            "cannot be confirmed."
        )
    if folded is None:
        questions.append(
            "No settlement rows are present in this snapshot; variance cannot be computed."
        )
    if not case.bank_rows:
        questions.append("No bank statement row is linked to this transaction in this snapshot.")
    if quote is not None:
        if not quote.instrument_known:
            questions.append(
                f"Instrument type {safe_prose(quote.instrument_type, limit=48)} is outside the configured "
                "instrument list; FeeEngine used the default rate card."
            )
        if quote.date_source == "none":
            questions.append(
                "No effective date is available on either leg; FeeEngine used the latest rate card."
            )
        elif not quote.date_in_rate_history:
            questions.append(
                f"Effective date {safe_prose(quote.date_used, fallback='none', limit=32)} "
                "precedes the earliest rate card; confirm "
                "which historical card applies."
            )
    if null_currency:
        questions.append(
            "Currency is NULL on at least one leg; NULL means unknown and is not defaulted, "
            "so currency agreement cannot be confirmed."
        )
    if currency_conflict and case.status != EXCEPTION_CURRENCY_MISMATCH:
        questions.append(
            "Both legs declare different currencies; no conversion is performed and the "
            "published status conflicts with currency evidence."
        )
    if folded is not None and folded.partial:
        questions.append(
            "Multiple distinct settlement rows were summed; confirm that they are "
            "instalments of the same transaction rather than regenerated duplicates."
        )
    if (
        case.webhook is not None
        and case.webhook.amount_paise is not None
        and case.webhook.amount_paise < 0
    ):
        questions.append(
            "Gateway amount is negative (refund or reversal); fee math is skipped and the "
            "settlement schema has no debit leg."
        )
    if case.status == EXCEPTION_REVERSAL and not (
        case.webhook is not None
        and case.webhook.amount_paise is not None
        and case.webhook.amount_paise < 0
    ):
        questions.append(
            "No signed debit settlement leg exists in this snapshot to match the reversal."
        )
    if case.status == EXCEPTION_LATE_UNRESOLVED:
        questions.append(
            "SLA breach timestamps are not present in this snapshot; timing cannot be "
            "independently verified."
        )
    if case.status in {EXCEPTION_DUPLICATE_WEBHOOK, EXCEPTION_DUPLICATE_SETTLEMENT}:
        questions.append(
            "Duplicate grouping metadata is not present in this snapshot; redelivery counts "
            "cannot be independently verified."
        )
    return list(dict.fromkeys(questions))


def _classify(
    context: CaseContext,
    *,
    webhook_currency: str | None,
    settlement_currencies: list[str],
    currency_conflict: bool,
) -> tuple[str, str, str]:
    """Return (root_cause, summary, next_step) for the published status."""
    case = context.case
    status = case.status
    quote = context.fee_quote
    folded = context.folded
    variance = context.variance_paise if context.variance_paise is not None else 0
    magnitude = abs(variance)

    if status == MATCHED:
        if quote is not None and folded is not None:
            if context.within_tolerance:
                if variance == 0:
                    summary = (
                        f"Published status is MATCHED. Gross {fmt_money(quote.gross_paise)}, "
                        f"fee {fmt_money(quote.fee_paise)}, GST {fmt_money(quote.gst_paise)}, "
                        f"expected net {fmt_money(quote.net_paise)}; settled total "
                        f"{fmt_money(folded.total_paise)} is an exact match."
                    )
                else:
                    summary = (
                        f"Published status is MATCHED. Gross {fmt_money(quote.gross_paise)}, "
                        f"fee {fmt_money(quote.fee_paise)}, GST {fmt_money(quote.gst_paise)}, "
                        f"expected net {fmt_money(quote.net_paise)}; settled total "
                        f"{fmt_money(folded.total_paise)} differs by {fmt_money(magnitude)}, "
                        f"inside tolerance {fmt_money(quote.tolerance_paise)}."
                    )
                if folded.partial:
                    root = (
                        "Expected net equals the summed instalment total within the "
                        "configured tolerance."
                    )
                else:
                    root = "Expected net equals the settled total within the configured tolerance."
                return (
                    root,
                    summary,
                    "No action required; the published verdict is supported by the recomputed "
                    "fee math.",
                )
            return (
                "The published verdict conflicts with the recomputed fee math: settled total "
                "is outside tolerance.",
                (
                    f"Published status is MATCHED, but recomputed expected net "
                    f"{fmt_money(quote.net_paise)} differs from settled total "
                    f"{fmt_money(folded.total_paise)} by {fmt_money(magnitude)}, beyond "
                    f"tolerance {fmt_money(quote.tolerance_paise)}."
                ),
                "Route to a human reviewer: the recomputed fee math does not support the "
                "published verdict.",
            )
        missing = []
        if quote is None:
            missing.append("no fee quote could be computed")
        if folded is None:
            missing.append("no settlement row is present")
        return (
            "The published verdict cannot be independently recomputed because a required "
            "leg is missing from this snapshot.",
            "Published status is MATCHED, but the snapshot does not contain enough evidence "
            "to recompute the fee match: " + " and ".join(missing) + ".",
            "Request the missing leg before relying on the published verdict.",
        )

    if status == EXCEPTION_FEE_MISMATCH:
        if quote is not None and folded is not None:
            if not context.within_tolerance:
                direction = "short" if variance > 0 else "over"
                return (
                    "Settlement amount differs from the fee-engine expected net beyond the "
                    "configured tolerance.",
                    (
                        f"Published status is EXCEPTION_FEE_MISMATCH. Gross "
                        f"{fmt_money(quote.gross_paise)}, fee {fmt_money(quote.fee_paise)}, "
                        f"GST {fmt_money(quote.gst_paise)}, expected net "
                        f"{fmt_money(quote.net_paise)}; settled total "
                        f"{fmt_money(folded.total_paise)} is {direction} by "
                        f"{fmt_money(magnitude)}, outside tolerance "
                        f"{fmt_money(quote.tolerance_paise)}."
                    ),
                    "A human reviewer should confirm the rate card version and settle the "
                    "difference through a maker-checker correction; the agent applies nothing.",
                )
            return (
                "The published exception conflicts with the recomputed fee math: settled "
                "total is within tolerance.",
                (
                    f"Published status is EXCEPTION_FEE_MISMATCH, but recomputed expected net "
                    f"{fmt_money(quote.net_paise)} is within tolerance "
                    f"{fmt_money(quote.tolerance_paise)} of settled total "
                    f"{fmt_money(folded.total_paise)}."
                ),
                "Route to a human reviewer: the settlement is within fee tolerance, so the "
                "published exception is unsupported by this snapshot.",
            )
        missing = []
        if quote is None:
            missing.append("no fee quote could be computed")
        if folded is None:
            missing.append("no settlement row is present")
        return (
            "The published fee exception cannot be recomputed because a required leg is "
            "missing from this snapshot.",
            "Published status is EXCEPTION_FEE_MISMATCH, but the fee difference cannot be "
            "recomputed from this snapshot: " + " and ".join(missing) + ".",
            "Request the missing leg before recomputing the fee difference.",
        )

    if status == EXCEPTION_MISSING_WEBHOOK:
        settled = (
            f"; a settlement row of {fmt_money(folded.total_paise)} is present"
            if folded is not None
            else ""
        )
        return (
            "Gateway webhook leg is absent; gross amount and fee cannot be derived from a "
            "gateway event.",
            "Published status is EXCEPTION_MISSING_WEBHOOK. No gateway webhook row exists in "
            f"this snapshot{settled}.",
            "Ask the gateway provider to replay or confirm the missing webhook, then rerun "
            "reconciliation on a new snapshot.",
        )

    if status == EXCEPTION_MISSING_BANK_STATEMENT:
        if case.bank_rows:
            summary = (
                "Published status is EXCEPTION_MISSING_BANK_STATEMENT. Bank rows are linked "
                "but do not corroborate the transaction within the bank matching rules."
            )
        else:
            summary = (
                "Published status is EXCEPTION_MISSING_BANK_STATEMENT. No bank statement row "
                "is linked to this transaction in this snapshot."
            )
        return (
            "Bank statement evidence for this transaction is absent or insufficient in this "
            "snapshot.",
            summary,
            "Request or re-import the bank statement covering the settlement date and rerun "
            "the bank leg; the published exception stays until then.",
        )

    if status == EXCEPTION_CURRENCY_MISMATCH:
        settlement_text = _settlement_currency_text(settlement_currencies, context)
        webhook_text = (
            safe_prose(webhook_currency, limit=24)
            if webhook_currency
            else ("NULL" if case.webhook is not None else "absent")
        )
        if currency_conflict:
            return (
                "The gateway and settlement legs declare different currencies; no conversion "
                "is performed.",
                (
                    f"Published status is EXCEPTION_CURRENCY_MISMATCH. Webhook declares "
                    f"currency {webhook_text}; settlement declares currency {settlement_text}. "
                    "No conversion is performed."
                ),
                "Route to a human reviewer to confirm the declared currencies with the "
                "provider; no conversion or defaulting is performed.",
            )
        if webhook_currency is None or not settlement_currencies:
            return (
                "A currency leg is NULL or absent, so currency disagreement cannot be "
                "confirmed; NULL is never defaulted.",
                (
                    f"Published status is EXCEPTION_CURRENCY_MISMATCH. Webhook declares "
                    f"currency {webhook_text}; settlement declares currency {settlement_text}."
                ),
                "Route to a human reviewer to obtain the missing currency declaration; never "
                "default it.",
            )
        return (
            "The published currency mismatch is not visible in the declared currencies on "
            "this snapshot.",
            (
                f"Published status is EXCEPTION_CURRENCY_MISMATCH, but both legs declare "
                f"currency {webhook_text}."
            ),
            "Route to a human reviewer: the declared currencies agree on this snapshot.",
        )

    if status == EXCEPTION_REVERSAL:
        webhook_amount = case.webhook.amount_paise if case.webhook is not None else None
        if webhook_amount is not None and webhook_amount < 0:
            summary = (
                "Published status is EXCEPTION_REVERSAL. The gateway webhook amount is "
                f"{fmt_money(webhook_amount)}; the settlement schema has no "
                "signed debit leg to match it."
            )
        else:
            summary = (
                "Published status is EXCEPTION_REVERSAL. The settlement schema has no signed "
                "debit leg to match a reversal."
            )
        if folded is not None:
            summary += f" A credit settlement of {fmt_money(folded.total_paise)} is present."
        return (
            "Refund or reversal is parked as an exception because the settlement schema has no "
            "debit leg to link against.",
            summary,
            "Route to a human reviewer with the gateway refund record; a signed debit "
            "settlement leg is required before netting.",
        )

    if status == EXCEPTION_LATE_UNRESOLVED:
        summary = (
            "Published status is EXCEPTION_LATE_UNRESOLVED. The case breached the SLA window "
            "and remains unresolved in this snapshot."
        )
        if quote is not None and folded is not None and context.within_tolerance:
            summary += (
                f" The recomputed fee math is inside tolerance: expected net "
                f"{fmt_money(quote.net_paise)} vs settled {fmt_money(folded.total_paise)}."
            )
        return (
            "The webhook or settlement arrived beyond the reconciliation SLA and the case "
            "remains unresolved.",
            summary,
            "Keep the breach record and route to a human reviewer; handle any late arrival "
            "with an append-only compensating event on a new snapshot.",
        )

    if status == PENDING_RECONCILIATION:
        if folded is not None:
            summary = (
                "Published status is PENDING_RECONCILIATION. Settlement rows total "
                f"{fmt_money(folded.total_paise)}; the cumulative total is not yet final."
            )
        else:
            summary = (
                "Published status is PENDING_RECONCILIATION. No settlement row is present yet."
            )
        return (
            "The transaction is awaiting settlement or a later reconciliation batch.",
            summary,
            "Wait for the next settlement batch and rerun; partial settlement totals are not "
            "judged as fee mismatches.",
        )

    if status == EXCEPTION_DUPLICATE_WEBHOOK:
        return (
            "The webhook leg was flagged as a duplicate delivery.",
            "Published status is EXCEPTION_DUPLICATE_WEBHOOK; the snapshot carries this "
            "transaction in the duplicate-delivery exception.",
            "Route to a human reviewer to confirm the duplicate delivery; redelivery counts "
            "stay in the audit trail.",
        )

    if status == EXCEPTION_DUPLICATE_SETTLEMENT:
        if folded is not None:
            summary = (
                "Published status is EXCEPTION_DUPLICATE_SETTLEMENT; the snapshot folds "
                f"{folded.row_count} settlement rows to {folded.distinct_count} distinct rows "
                f"totalling {fmt_money(folded.total_paise)}."
            )
        else:
            summary = "Published status is EXCEPTION_DUPLICATE_SETTLEMENT."
        return (
            "The settlement leg was flagged as a duplicate settlement.",
            summary,
            "Route to a human reviewer to verify the duplicate settlement rows and request a "
            "bank reversal if confirmed.",
        )

    if status == EXCEPTION_INVALID:
        return (
            "The transaction failed input validation and is parked as invalid.",
            "Published status is EXCEPTION_INVALID; unvalidated input is not reconciled.",
            "Quarantine the row and request a corrected source file or webhook; unvalidated "
            "input is not reconciled.",
        )

    return (
        "Published status is not recognised by the investigator.",
        f"Published status {status} is outside the known reconciliation taxonomy.",
        "Route to a human reviewer for manual investigation.",
    )


def _confidence(
    context: CaseContext,
    *,
    currency_conflict: bool,
    null_currency: bool,
    fallback_fired: bool,
) -> Confidence:
    case = context.case
    status = case.status
    quote = context.fee_quote
    folded = context.folded
    has_both = quote is not None and folded is not None
    base: Confidence
    if status == MATCHED:
        if has_both and context.within_tolerance:
            base = "low" if currency_conflict else "high"
        elif has_both:
            base = "low"
        else:
            base = "medium"
    elif status == EXCEPTION_FEE_MISMATCH:
        if has_both:
            base = "low" if (context.within_tolerance or currency_conflict) else "high"
        else:
            base = "medium"
    elif status == EXCEPTION_CURRENCY_MISMATCH:
        webhook_currency, settlement_currencies = _declared_currencies(context)
        if currency_conflict:
            base = "high"
        elif webhook_currency is not None and settlement_currencies:
            base = "low"
        else:
            base = "medium"
    elif status in {
        EXCEPTION_MISSING_WEBHOOK,
        EXCEPTION_MISSING_BANK_STATEMENT,
        EXCEPTION_REVERSAL,
        EXCEPTION_LATE_UNRESOLVED,
        PENDING_RECONCILIATION,
        EXCEPTION_DUPLICATE_WEBHOOK,
        EXCEPTION_DUPLICATE_SETTLEMENT,
        EXCEPTION_INVALID,
    }:
        base = "medium"
    else:
        return "low"
    if base == "high" and (
        fallback_fired
        or null_currency
        or (currency_conflict and status != EXCEPTION_CURRENCY_MISMATCH)
    ):
        base = "medium"
    if status not in {MATCHED, EXCEPTION_FEE_MISMATCH} and not fallback_fired and base == "medium":
        return "medium"
    return base


def investigate(context: CaseContext) -> AgentDossier:
    """Compose a verifier-ready dossier from deterministic tool outputs."""
    case = context.case
    quote = context.fee_quote
    webhook_currency, settlement_currencies = _declared_currencies(context)
    declared_currency_conflict = bool(
        webhook_currency
        and settlement_currencies
        and any(code != webhook_currency for code in settlement_currencies)
    )
    null_currency = bool(
        (case.webhook is not None and case.webhook.currency is None)
        or any(row.currency is None for row in case.settlements)
    )
    fallback_fired = bool(
        quote is not None
        and (
            not quote.instrument_known
            or quote.date_source == "none"
            or not quote.date_in_rate_history
        )
    )
    root_cause, summary, next_step = _classify(
        context,
        webhook_currency=webhook_currency,
        settlement_currencies=settlement_currencies,
        currency_conflict=declared_currency_conflict,
    )
    unresolved = _unresolved_questions(
        context,
        currency_conflict=declared_currency_conflict,
        null_currency=null_currency,
    )
    confidence = _confidence(
        context,
        currency_conflict=declared_currency_conflict,
        null_currency=null_currency,
        fallback_fired=fallback_fired,
    )
    return AgentDossier(
        snapshot_id=context.snapshot.snapshot_id,
        txn_id=case.txn_id,
        status_at_snapshot=case.status,
        root_cause=root_cause,
        summary=summary,
        findings=_build_findings(context),
        recommended_next_step=next_step,
        unresolved_questions=unresolved,
        confidence=confidence,
        composer="deterministic",
    )


def investigate_case(tools: ReconTools, txn_id: str) -> CaseInvestigation:
    """Run the read-only tool layer, compose a dossier and verify it."""
    context = tools.collect(txn_id)
    dossier = investigate(context)
    verification = verify_dossier(
        dossier,
        context.evidence,
        context.allowed_amounts,
        expected_snapshot_id=context.snapshot.snapshot_id,
    )
    return CaseInvestigation(
        snapshot=context.snapshot,
        summary=context.summary,
        case=context.case,
        folded_settlement=context.folded,
        fee_quote=context.fee_quote,
        variance_paise=context.variance_paise,
        within_tolerance=context.within_tolerance,
        evidence=context.evidence,
        dossier=dossier,
        verification=verification,
        tool_trace=context.tool_trace,
    )
