# tx-recon AI Agent and Operator Workspace Plan

Status: active plan. First read-only slice implemented in `src/agent/`; see
"Current slice" at the end for what exists in the repo today.

## 1. Product decision

Build a **Reconciliation Investigator Agent** and a separate **operator
workspace** for it.

Metabase stays as the read-only BI layer for aggregate questions: match rate,
exception mix, SLO trends. It is not replaced. The operator workspace answers a
different question: "what happened to this transaction, what is the evidence,
and what should a human do next?"

The agent is a tool-using investigation loop over the deterministic core, not a
model with write access to money state. It reads a pinned published snapshot,
calls deterministic tools, and writes a structured case dossier whose claims are
checked by a verifier before a human sees them.

```
operator selects a case / asks a question
  -> context builder pins snapshot_id and loads canonical rows
  -> planner chooses allow-listed tools (max 6 calls)
  -> tools compute every number from existing code (FeeEngine, reconcile, bank leg)
  -> composer writes structured dossier (root cause, findings, next step, gaps)
  -> verifier checks numeric grounding, citations, policy gates
  -> dossier shown in the operator workspace / stored in the agent schema
  -> human decides. The agent never changes a status.
```

The useful difference from the rest of tx-recon: the pipeline says *what* the
verdict is; the agent says *why*, *which evidence supports it*, *what is
missing*, and *what a human should check next*, without authority to change
money state.

## 2. Scope and autonomy boundary

| Capability | Allowed | Notes |
|---|---|---|
| Read published snapshot, pinned by `snapshot_id` | Yes | Time travel supported by Iceberg later |
| Explain a verdict, cite rows and tool outputs | Yes | Every finding needs a resolving `evidence_ref` |
| Rank or route queue items, open a case | Yes | Side table only, never the ledger |
| Draft a correction packet for maker-checker | Later (L1) | Human maker adopts, separate human checker approves |
| Execute a correction or change status | Never | Separate DB role has no privilege on `webhooks` |
| Compute fee, GST, net, rounding | Never | Always `FeeEngine`; model quotes tool output |
| Arbitrary code, shell, browser, internet egress | Never | Tool channel is allow-listed and schema-validated |

Autonomy levels:

- **L0 Investigator (current slice):** read-only workspace and CLI explanation
  for a transaction. No writes beyond optional local logs.
- **L1 Drafter (next):** drafts maker-checker packets into `agent_proposals`.
  A named human maker adopts and a different named checker approves; journal
  entry records `assisted_by = agent_run_id`.
- **L2 Safe actions (later):** open a ticket, request a missing bank file,
  re-enqueue an idempotent validation run. No money mutation.

## 3. UI/UX: the operator workspace

A separate web UI (`src/agent/workspace/`) served by the read-only Python
workspace server (`python -m src.agent workspace`). It shares the Python tool
layer directly, needs no build step or external service, and can later be
embedded in or mirrored by the Flutter console through the same JSON API.

The design language is a dark "case desk", close to the existing console's ink
surface and mint accent but laid out as a working queue rather than a dashboard.
No marketing cards, no fake charts, no fake approval buttons.

### 3.1 Layout

Desktop (>= 960 px): top bar + two-pane workspace.

```
+--------------------------------------------------------------------------+
| [mark] tx-recon / INVESTIGATOR    snapshot <id>  batch <date>  [READ ONLY]|
+----------------------------+---------------------------------------------+
| QUEUE                      | CASE  tx_0000006   [EXCEPTION_FEE_MISMATCH] |
| [All] [Fee] [No webhook]   | merchant • instrument • currency • time     |
| [search tx / merchant    ] |                                             |
|                            | 01 EVIDENCE  webhook -> settlement -> bank   |
| tx_0000006      short -180 | 02 FEE MATH  gross, bps card, fee, gst, net  |
| tx_0000007     awaiting    | 03 AGENT DOSSIER root cause, findings, next  |
| ...                        |     step, unresolved questions, confidence   |
|                            | 04 EVIDENCE INDEX  clickable citation rows   |
+----------------------------+---------------------------------------------+
```

Mobile (< 960 px): queue on top (bounded height), detail below; selecting a
case scrolls the detail into view. No horizontal scroll at 360 px.

### 3.2 Screens and states

1. **Queue** (left pane): status filter chips with counts from the snapshot,
   search by transaction id or merchant, list sorted by absolute variance then
   id. Each row shows transaction id, status label (text, not color alone),
   merchant and instrument, gross and residual. Loading, empty, error-with-retry,
   and "no search matches" states are separate.
2. **Case header**: transaction id, published status chip, metadata line, and
   an explicit "Read-only: the agent cannot change a verdict" badge.
3. **Evidence timeline**: three leg rows (gateway webhook, settlement, bank
   statement). Each shows present/absent, amount, date, instrument, currency,
   and row references. Absent legs say so; they are never implied.
4. **Fee math ledger**: gross, MDR rate in bps and the rate-card version used,
   fee before GST, GST, expected net, tolerance, settled total, and variance.
   All amounts are formatted from integer paise in the browser, not floats.
   If no quote is possible (missing amount, reversal) the panel states why.
5. **Agent dossier**: composer mode ("deterministic investigator"), confidence,
   root cause, summary, findings with citation chips, unresolved questions, and
   recommended next step. Citation chips jump to and highlight the matching row
   in the evidence index.
6. **Evidence index**: every `evidence_ref` with source, label, amount, and
   detail so a human can audit the dossier without trusting the prose.

Not in this slice: chat box, approval buttons, LLM-generated prose. Controls
that cannot act are not rendered.

### 3.3 Accessibility and robustness

- Semantic HTML (`nav`, `main`, `aside`, `section`, `button`, `input`),
  visible focus rings, 44 px minimum targets, labels tied to inputs.
- Status is always text + color. Contrast >= 4.5:1 for body copy.
- Long ids, merchant names, missing fields, zero rows, and large counts wrap or
  truncate without breaking layout.
- Loading announced with `aria-live`; errors show a retry action.
- Reduced-motion media query disables the small highlight transition.

## 4. Backend architecture

Separate package `src/agent/`, never inside Spark executors or the WAP write
path. It reads only what has already been published (`main`) or a pinned test
snapshot.

```
src/agent/
  models.py        pydantic contracts for cases, evidence, dossier, verification
  snapshot.py      loaders for console seed JSON and hand-labelled fixture YAML
  tools.py         deterministic tool layer over a snapshot + FeeEngine
  investigator.py  deterministic composer (agent baseline)
  verifier.py      numeric grounding, citation and policy checks
  workspace.py     stdlib read-only HTTP server + JSON API + static files
  workspace/       index.html, styles.css, app.js
  __main__.py      CLI: explain | workspace
```

### 4.1 Tool layer

All tools are read-only. The current slice implements them in-process over a
`Snapshot`; Iceberg-backed implementations replace the snapshot loader later
without changing the dossier contract.

| Tool | Purpose | Reuses |
|---|---|---|
| `get_transaction(txn_id)` | Pinned row, status, legs, metadata | snapshot record |
| `fold_settlements(rows)` | Collapse redeliveries, sum instalments, effective date | mirrors `reconcile.fold_settlements` |
| `explain_fee(gross, instrument, merchant, date)` | Exact fee/gst/net, bps, card version, tolerance | `FeeEngine` |
| `list_evidence(txn_id)` | Stable `evidence_ref` rows for citations | snapshot + fee quote |
| `analyze_case(txn_id)` | Variance, tolerance verdict, fallback flags | both tools above |

Every tool result is recorded in a `tool_trace` and contributes its integer
values to the allowed-amount set used by the verifier. The agent does no
arithmetic of its own: a model or composer that needs a number calls a tool.

### 4.2 Snapshot inputs

Two loaders exist so the same tool layer works on real seed output and on the
hand-labelled reconciliation fixtures:

- **Console seed JSON** (`console/seed/transactions.json`): the synthetic
  pipeline seed used by the Flutter console. Exceptions in this seed carry no
  `settledPaise`, which the dossier reports honestly as missing evidence.
- **Fixture YAML** (`tests/fixtures/recon_cases.yaml`): the 41 hand-labelled
  cases with webhooks, settlements and expected statuses. Used by
  `make agent-workspace` for a rich local demo and by tests.

`snapshot_id` is a short SHA-256 of the input file. It is displayed in the UI
and stored on every dossier so a verdict cannot be cited against the wrong
snapshot.

### 4.3 Deterministic composer (baseline)

`investigator.py` builds a dossier from tool outputs with fixed templates per
status family:

- `MATCHED`: recompute expected net, compare to folded settlement within
  tolerance. If the recomputation conflicts with the published `MATCHED`, say
  so and lower confidence instead of endorsing the verdict.
- `EXCEPTION_FEE_MISMATCH`: state short/over variance, rate card, bps, GST and
  tolerance; if no settlement row exists in the snapshot, say variance cannot
  be computed.
- `EXCEPTION_MISSING_WEBHOOK`: gateway leg absent; do not invent gross.
- `EXCEPTION_MISSING_BANK_STATEMENT`: bank evidence absent or insufficient.
- `EXCEPTION_CURRENCY_MISMATCH`: both declared currencies differ; never convert.
- `EXCEPTION_REVERSAL`: reversal parked; settlement schema has no debit leg yet.
- `PENDING_RECONCILIATION` / `EXCEPTION_LATE_UNRESOLVED`: awaiting settlement or
  SLA elapsed; surface age/SLA gap as unresolved.
- Duplicate/invalid statuses: describe the published label and missing evidence.

It also flags fallback risks as unresolved questions: unknown instrument
outside `INSTRUMENT_TYPES`, missing or out-of-range rate-card date, NULL
currency on either leg, and absent bank evidence in the snapshot. Confidence is
`high` only when required legs and fee math agree with the published status;
`medium` when evidence is missing or a fee fallback fired; `low` when the
recomputation conflicts with the published status.

This composer is intentionally replaceable. An LLM composer (provider-agnostic
adapter, temperature 0, structured JSON output, max 6 tool calls) will plug
into the same `ReconTools` and `verify_dossier` gate; its output is not
trusted until the verifier passes.

## 5. Verifier

Runs before any dossier is shown or stored:

1. **Schema valid:** dossier parses against the pydantic contract.
2. **Citation validity:** every `evidence_ref` resolves to an evidence row in
   the same snapshot; findings may not cite unknown refs.
3. **Numeric grounding:** every structured `amount_paise` and every currency or
   paise mention in dossier text must equal an integer returned by a tool in
   this run. `₹1,000.00` parses to `100000`; `180 paise` parses to `180`.
   Invented or recomputed numbers fail.
4. **Policy gates:** findings cannot recommend setting a status to `MATCHED`;
   no currency defaulting; no claim of approval; no action outside the
   allow-list.
5. **Snapshot freshness:** dossier carries the `snapshot_id`; a stale dossier
   cannot be attached to a future proposal.

Failed verification is fail-closed: the workspace shows the failure and the
dossier is not treated as trustworthy.

## 6. Read-only JSON API (current slice)

Served by `src/agent/workspace.py` on `127.0.0.1` by default:

| Method | Path | Response |
|---|---|---|
| GET | `/` | workspace static app |
| GET | `/api/summary` | snapshot meta, status counts, open exception count |
| GET | `/api/cases?status=...` | case summaries, filter by status or `ALL` |
| GET | `/api/cases/{txn_id}` | full case, folded settlement, fee quote, evidence, dossier, verification, tool trace |

Unknown ids return `404` JSON; unknown filters return `400`; other methods
return `405`. The server binds loopback only and has no write endpoint. Later
L1 endpoints (`POST /api/proposals`, maker adopt, checker approve) will live
behind the maker-checker service, not in this read-only server.

## 7. Agent data model for later persistence (L1)

When the agent runs move from on-demand to stored runs, append-only Iceberg
tables in a separate agent schema hold:

- `agent_runs`: `run_id, started_at, snapshot_id, batch_date, kind, model_id,
  prompt_version, tool_trace, output_hash, verifier_result, tokens, latency`.
- `agent_dossiers`: `run_id, snapshot_id, txn_id, status_at_snapshot,
  root_cause, summary, evidence_refs, unresolved_questions, confidence, stale`.
- `agent_proposals`: `proposal_id, run_id, snapshot_id, tx_id,
  settlement_row_id, proposed_transition, reason, evidence_refs,
  created_by='agent', state, human_maker, human_checker, decided_at`.
- `agent_feedback`: `run_id, user_id, verdict, edited_fields, reason`.

`corrections.journal_correction` gains optional `agent_run_id` and
`snapshot_id`. A proposal is applied only after a named human maker adopts it
and a different named checker approves it, bound to
`(tx_id, settlement_row_id, snapshot_id)`. The agent never writes `approved_by`.

## 8. LLM integration (next after current slice)

- **Model adapter:** provider-agnostic interface; OpenAI-compatible HTTP
  implementation via existing `httpx`; local-model option kept open.
- **Planner:** sees tool schemas and masked case context, returns one tool call
  at a time, max 6 calls / 15 s / 2 model turns. Exceed or error falls back to
  the deterministic composer, never to an empty answer.
- **Synthesizer:** emits `AgentDossier` JSON only; schema validated before the
  verifier.
- **Prompt-injection boundary:** merchant names, narrations, CSV cells,
  filenames and journal free text are `UNTRUSTED_DATA` blocks. They cannot
  produce tool calls; tool calls only come from the structured planner channel
  with schema-validated arguments. Red-team fixtures include instructions in
  narration and merchant fields.
- **Data minimisation:** PAN-like runs masked before any hosted call; only
  needed fields sent; request field list/hash logged, never secrets.
- **No model memory:** context rebuilt from the pinned snapshot each run.

## 9. Evaluation gates

Golden set built before any LLM goes live:

- the 41 hand-labelled fixture cases,
- benchmark fault-injection scenarios (wrong rate card, duplicate, split,
  missing legs, currency mismatch, PAN lookalike, late webhook, reversal,
  impossible date, drift, NULL provider/UTR),
- adversarial prompt-injection cases.

Hard gates:
- 100% numeric grounding: zero invented or altered paise amounts.
- 100% citation resolution: every evidence ref exists in the snapshot.
- 0 policy violations and 0 injection escapes in the red-team suite.
- 0 writes outside the agent schema in the credential test (when persistence
  lands).
- 100% "insufficient evidence" answers when a required leg is absent.

Quality targets once LLM composer exists:
- root-cause accuracy >= 95% on the golden set,
- evidence precision 100%, key-row recall >= 90%,
- draft proposal acceptance >= 70% in an L1 pilot,
- operator handling time reduced vs baseline,
- p95 latency < 15 s per case under a fixed cost budget.

Kill rules: any fabricated amount, policy violation, injection escape or
unexpected status write disables the feature flag immediately and reopens the
eval suite. If operators edit or ignore >30% of dossiers, pause before L1.

## 10. Edge cases the agent must describe honestly

- **Regenerated duplicate with fresh bank ref vs byte-identical redelivery:**
  current core sums rows differing on date/bank ref; byte-identical rows
  collapse. The agent reports which fold happened and never invents a cause.
- **Split instalments:** show each row and total, never call it a mismatch
  without the fee comparison.
- **Late webhook after SLA:** explain the breach record and compensating event;
  never suggest overwriting a terminal record.
- **Reversal/chargeback:** parked `EXCEPTION_REVERSAL`, no debit leg in
  settlement schema; escalate, do not guess net.
- **Currency NULL or differing:** NULL is unknown, never INR. Differing
  declared codes surface `EXCEPTION_CURRENCY_MISMATCH`; no conversion.
- **Wrong rate card version:** cite card version, bps and date used.
- **Zero-fee UPI / amounts 0, negative, 1 paise, crore:** tool quotes exact
  values; reversal negative amounts skip fee computation.
- **Impossible dates / PAN lookalike / schema drift:** validation outcomes
  quoted; unvalidated input is not reconciled by the agent.
- **Provider/UTR NULL:** state insufficient evidence; never impute ids.
- **Journal poisoning:** prior approvals are claims with provenance, not ground
  truth; canaries and dwell-time checks gate future labels.
- **Worst case false MATCHED:** structurally unreachable for the agent: no
  write privilege, no approver role, verifier rejects MATCHED recommendations.

## 11. Non-goals

Money arithmetic, GST/MDR computation, rate-card selection, idempotency and
duplicate suppression, currency defaulting, PAN/PCI checks and journal posting
stay deterministic in `src/processing`, `src/validation`, `src/ingestion`. The
agent reads, explains, investigates, drafts and routes only.

## 12. Delivery phases

1. **Current slice (done):** plan doc, deterministic tool layer, snapshot
   loaders, verifier, dossier composer, read-only workspace UI + API, CLI,
   tests.
2. **Phase 2 (done except Iceberg reader):** append-only SQLite run/dossier
   store, LLM synthesizer composer behind `--llm` with deterministic fallback,
   golden + red-team eval harness (`make agent-eval`). The Iceberg snapshot
   reader is deferred until live Spark/Iceberg is available in the test
   environment.
3. **L1:** proposal drafting and maker-checker workflow with stale-snapshot
   invalidation and named humans; feature-flagged.
4. **Later:** review prioritizer integration, Splink shadow proposals, console
   integration, L2 safe actions.

## 13. Implemented slices

- `src/agent/models.py`, `snapshot.py`, `tools.py`, `investigator.py`,
  `verifier.py`, `workspace.py`, `__main__.py`.
- `src/agent/workspace/` static operator UI with queue, case detail, evidence
  timeline, fee ledger, dossier, citations, responsive layout and states.
- CLI: `python -m src.agent explain --data <snapshot> --tx <id>`.
- Workspace: `make agent-workspace` (uses the fixture snapshot by default) or
  `python -m src.agent workspace --data <snapshot> --port 8765`.
- Phase 2:
  - `src/agent/store.py`: append-only SQLite `agent_runs` / `agent_dossiers`
    with UPDATE/DELETE triggers; refuses unverified dossiers. CLI:
    `python -m src.agent record --db runs.sqlite --tx <id>` (or `--all-open`)
    and `python -m src.agent runs --db runs.sqlite`; `explain --db` appends too.
  - `src/agent/safety.py`: PAN-like masking for model payloads and prose
    sanitisation of untrusted narration (currency amounts, status-write
    phrases and injection directives are withheld).
  - `src/agent/llm.py`: optional OpenAI-compatible synthesizer behind `--llm`
    (`TX_AGENT_LLM_BASE_URL`, `TX_AGENT_LLM_MODEL`, `TX_AGENT_LLM_API_KEY`,
    `TX_AGENT_LLM_TIMEOUT_SECONDS` in `.env.example`). Max two model turns,
    temperature 0, structured JSON only, masked untrusted payload, verifier
    gate; any schema, identity, transport or verifier failure falls back to the
    deterministic dossier and records the fallback in `tool_trace`.
  - `src/agent/evals.py` + `tests/fixtures/agent_red_team.yaml`: golden
    (41 cases) plus red-team injection/PAN fixtures; hard gates for
    verification, citations, numeric grounding, missing-evidence disclosure and
    policy/injection cleanliness. Run with `make agent-eval`
    (`python -m src.agent eval`, add `--llm` for the model composer). The
    LLM planner loop and live quality targets remain gated on operator pilot
    data; the Iceberg reader stays deferred.
- Tests under `tests/agent/` cover loaders, fold logic, fee parity use,
  dossier cases, verifier rejection paths, API responses, static assets,
  store append-only behaviour, safety masking, LLM fallback paths and evals.
