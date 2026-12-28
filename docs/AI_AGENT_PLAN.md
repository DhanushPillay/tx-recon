# tx-recon AI Agent and Operator Workspace Plan

Status: active plan. L0 investigator, feature-flagged L1 proposals, L2 safe
action requests, read-only prioritizer, shadow ER proposals, the Iceberg
snapshot exporter and the console review-priority tab are implemented; see
"Implemented slices" at the end for what exists in the repo today.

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
| Draft a correction packet for maker-checker | Yes, flag-gated (L1) | Human maker adopts, separate human checker approves; routing actions only |
| Queue a safe action request | Yes, flag-gated (L2) | Allow-listed non-money actions only; append-only queue |
| Execute a correction or change status | Never | Separate DB role has no privilege on `webhooks` |
| Compute fee, GST, net, rounding | Never | Always `FeeEngine`; model quotes tool output |
| Arbitrary code, shell, browser, internet egress | Never | Tool channel is allow-listed and schema-validated |

Autonomy levels:

- **L0 Investigator (implemented):** read-only workspace and CLI explanation
  for a transaction. No writes beyond optional local logs.
- **L1 Drafter (implemented, `TX_AGENT_L1_ENABLED=1`):** drafts routing
  proposals into `agent_proposals`. A named human maker adopts and a different
  named checker approves against the active snapshot; approval is recorded in
  the agent store only, and journal entries can carry optional
  `agent_run_id` / `snapshot_id` lineage. Proposals never write a published
  status or `MATCHED`.
- **L2 Safe actions (implemented, `TX_AGENT_L2_ENABLED=1`):** queues
  allow-listed requests to open a ticket, request a missing bank file or
  enqueue an idempotent validation run. Append-only, idempotency-keyed, and no
  money or reconciliation-status mutation.

## 3. UI/UX: the operator workspace

A separate web UI (`src/agent/workspace/`) served by the read-only Python
workspace server (`python -m src.agent workspace`). It shares the Python tool
layer directly and needs no build step or external service. The Flutter
console now has its own read-only "Review priority" tab backed by a Serverpod
endpoint and a Dart port of the deterministic priority policy over the console
seed rows (`deterministic-priority-v1-console`); it does not call this
loopback-only server and does not change status or money values.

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
  llm.py           optional OpenAI-compatible composer with deterministic fallback
  safety.py        PAN-like masking and untrusted prose sanitisation
  evals.py         golden + red-team eval gates
  store.py         append-only SQLite runs, dossiers, proposals, feedback, safe actions
  proposals.py     L1 routing proposals, flag and transition allow-list
  safe_actions.py  L2 allow-listed action validation and idempotency
  prioritize.py    deterministic review priority queue
  shadow_er.py     native Fellegi-Sunter shadow link proposals
  iceberg_snapshot.py  read-only Iceberg snapshot reader/exporter
  workspace.py     stdlib read-only HTTP server + JSON API + static files
  workspace/       index.html, styles.css, app.js
  __main__.py      CLI: explain | workspace | record | runs | eval | prioritize |
                   shadow | propose | proposals | adopt | approve | reject |
                   feedback | act | safe-actions | iceberg-export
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

This composer is intentionally replaceable. The optional LLM synthesizer
(`--llm`) plugs into the same `ReconTools` and `verify_dossier` gate with
temperature 0, structured JSON output, masked payload and deterministic
fallback; its output is not trusted until the verifier passes. The multi-turn
LLM planner loop is not implemented.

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
| GET | `/api/priority?status=...&limit=...` | deterministic priority queue for open or filtered cases |
| GET | `/api/shadow?threshold_bps=...&limit=...` | read-only Fellegi-Sunter shadow link proposals |

Unknown ids return `404` JSON; unknown filters or bad query values return
`400`; other methods return `405` and request bodies are drained before
closing so Windows clients do not race a connection reset. The server binds
loopback only and has no write endpoint. L1 maker-checker mutations
(`propose`, `adopt`, `approve`, `reject`) and L2 safe-action requests run
through the feature-flagged CLI over the local SQLite agent store, not this
read-only HTTP server.

## 7. Agent data model (implemented SQLite store)

`src/agent/store.py` keeps agent state in a separate SQLite database, never in
the reconciliation tables:

- `agent_runs`: run id, snapshot id, batch date, kind, composer, model id,
  prompt version, tool trace, output hash, verifier result, tokens, latency and
  case count. Append-only via UPDATE/DELETE triggers.
- `agent_dossiers`: run id, snapshot id, transaction id, status, confidence,
  composer, dossier JSON, verification result. Append-only.
- `agent_proposals`: proposal id, run id, snapshot id, tx id, settlement row
  id, proposed routing transition, reason, evidence refs, `created_by='agent'`,
  state (`DRAFTED`/`ADOPTED`/`APPROVED`/`REJECTED`/`STALE`), confidence,
  composer, timestamps and named human maker/checker. Payload fields are
  immutable; deletes are blocked; state transitions are guarded by triggers;
  named humans are required for adoption/approval/rejection and maker must
  differ from checker. Stale snapshots move open proposals to `STALE`.
- `agent_feedback`: append-only operator feedback records keyed to a run.
- `agent_safe_actions`: append-only queue of allow-listed actions with unique
  idempotency key, `QUEUED` state, named requester and validated JSON payload.

`corrections.journal_correction` accepts optional `agent_run_id` and
`snapshot_id` lineage. A proposal is only a routing packet; approval records
human maker/checker in the agent store and never writes `approved_by` or a
published status. Append-only Iceberg tables and a separate DB role remain the
production target when the agent moves off local SQLite.

## 8. LLM integration (synthesizer implemented; planner absent)

- **Model adapter (implemented):** OpenAI-compatible HTTP implementation via
  existing `httpx` configured by `TX_AGENT_LLM_BASE_URL`, `TX_AGENT_LLM_MODEL`,
  `TX_AGENT_LLM_API_KEY` and `TX_AGENT_LLM_TIMEOUT_SECONDS`; local-model option
  kept open. Live evaluation requires provider credentials.
- **Planner (not implemented):** intended to see tool schemas and masked case
  context, return one tool call at a time, max 6 calls / 15 s / 2 model turns,
  and fall back to the deterministic composer on error or exceedance.
- **Synthesizer (implemented):** emits `AgentDossier` JSON only; schema
  validated before the verifier, max two model turns, masked payload, any
  schema/identity/transport/verifier failure falls back to the deterministic
  dossier with the fallback recorded in `tool_trace`.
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

Quality targets for the live LLM composer (not yet measured without provider
credentials; offline eval gates cover deterministic and fallback paths):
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
2. **Phase 2 (done):** append-only SQLite run/dossier store, LLM synthesizer
   composer behind `--llm` with deterministic fallback, golden + red-team eval
   harness (`make agent-eval`), and the read-only Iceberg snapshot reader /
   fixture exporter (`iceberg-export`). Live Spark/Iceberg verification still
   needs a local Nessie/Trino stack.
3. **L1 (done):** proposal drafting and maker-checker workflow with
   stale-snapshot invalidation and named humans; feature-flagged via
   `TX_AGENT_L1_ENABLED`.
4. **Roadmap follow-ons (done):** deterministic review prioritizer, native
   Fellegi-Sunter shadow proposals (Splink is not installed; a self-contained
   implementation is used instead), read-only console review-priority tab, and
   flag-gated L2 safe-action requests via `TX_AGENT_L2_ENABLED`.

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
- Roadmap slices:
  - `src/agent/prioritize.py`: deterministic `P1`-`P4` queue policy
    `deterministic-priority-v1` over status weight, variance beyond tolerance
    and dossier confidence. CLI `python -m src.agent prioritize --data ...`;
    workspace `GET /api/priority`. The Flutter console adds a read-only
    "Review priority" tab and Serverpod `agent.priority(limit:)` endpoint using
    the Dart port `deterministic-priority-v1-console` over console seed rows.
  - `src/agent/shadow_er.py`: read-only Fellegi-Sunter shadow link proposals
    (`REVIEW_SHADOW_LINK`, default 7000 bps, no writes to reconciliation
    tables). CLI `python -m src.agent shadow --db ...` stores a `shadow-er` run
    and proposals; workspace `GET /api/shadow`. Uses a self-contained model
    because `splink` is not installed.
  - `src/agent/proposals.py` + `src/agent/store.py`: feature-flagged L1
    `propose`, `proposals`, `adopt`, `approve`, `reject`, `feedback` commands.
    Proposals bind `(tx_id, settlement_row_id, snapshot_id)`, allow routing
    actions only, reject `MATCHED`, invalidate stale snapshots and require
    distinct named human maker and checker.
  - `src/agent/safe_actions.py` + store: feature-flagged L2 `act` and
    `safe-actions` commands for `OPEN_TICKET`, `REQUEST_MISSING_BANK_FILE` and
    `ENQUEUE_IDEMPOTENT_VALIDATION`; payloads reject money/status fields,
    requests are idempotent and append-only.
  - `src/agent/iceberg_snapshot.py`: read-only Spark-table snapshot reader and
    YAML exporter. CLI `python -m src.agent iceberg-export --out <path>`.
    Tested through a fake Spark/DataFrame abstraction; live Iceberg/Nessie/Trino
    integration tests still need a running local stack.
  - `src/processing/corrections.py`: optional `agent_run_id` and `snapshot_id`
    lineage on journal entries.
  - Console: `console/tx_recon_console/` Serverpod `AgentEndpoint.priority`
    plus Flutter `PriorityScreen`; read-only ordering, no write controls.
  - Limitations: live LLM eval needs configured provider credentials; LLM
    planner loop is absent; Splink package is not used; production Iceberg
    agent tables/DB role are not yet provisioned; console policy is a separate
    simplified port without raw settlement-fold or currency-conflict signals.
- Tests under `tests/agent/` cover loaders, fold logic, fee parity use,
  dossier cases, verifier rejection paths, API responses, static assets,
  store append-only behaviour, proposals/maker-checker, safe actions, priority,
  shadow ER, Iceberg fixture export, safety masking, LLM fallback paths and
  evals.
