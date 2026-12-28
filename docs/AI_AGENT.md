# tx-recon AI Investigator Agent

The AI investigator is a read-only agent that explains one reconciliation
verdict at a time: what happened to this transaction, which evidence supports
the answer, what is missing, and what a human should check next. It runs in
`src/agent/` over a pinned published snapshot, calls deterministic tools for
every number, and writes a structured case dossier that a verifier checks
before anyone sees it.

It is deliberately not a model with write access to money state. Metabase
stays the BI layer for aggregate questions (match rate, exception mix, SLO
trends); the agent workspace answers the per-transaction question the
dashboard cannot.

```
operator selects a case
  -> context builder pins snapshot_id and loads canonical rows
  -> deterministic tools compute every number (FeeEngine, fold, bank leg)
  -> composer writes the dossier (root cause, findings, next step, gaps)
       deterministic by default; LLM behind --llm
  -> verifier checks numeric grounding, citations, policy gates
  -> dossier shown in the operator workspace and/or stored in the agent store
  -> human decides. The agent never changes a status.
```

## Autonomy boundary

| Capability | Allowed | Notes |
|---|---|---|
| Read published snapshot, pinned by `snapshot_id` | Yes | Iceberg-backed reader included; needs a live Nessie/Trino stack (below) |
| Explain a verdict, cite rows and tool outputs | Yes | Every finding needs a resolving `evidence_ref` |
| Rank or route queue items, open a case | Yes | Agent side tables only, never the ledger |
| Draft a routing proposal for maker-checker | Yes, flag-gated (L1) | Routing actions only; named human maker adopts, different named checker approves |
| Queue a safe-action request | Yes, flag-gated (L2) | Allow-listed non-money actions only; append-only queue |
| Execute a correction or change status | Never | No privilege on the reconciliation tables |
| Compute fee, GST, net, rounding | Never | Always `FeeEngine`; the composer quotes tool output |
| Arbitrary code, shell, browser, internet egress | Never | Tool channel is allow-listed and schema-validated |

Three levels exist, all implemented:

- **L0 Investigator:** read-only workspace and CLI explanation. No writes
  beyond optional local logs.
- **L1 Drafter** (`TX_AGENT_L1_ENABLED=1`, off by default): drafts routing
  proposals into `agent_proposals`. A named human maker adopts and a
  different named checker approves against the active snapshot; approval is
  recorded in the agent store only, and journal entries can carry optional
  `agent_run_id` / `snapshot_id` lineage. Proposals never write a published
  status or `MATCHED`.
- **L2 Safe actions** (`TX_AGENT_L2_ENABLED=1`, off by default): queues
  allow-listed requests to open a ticket, request a missing bank file, or
  enqueue an idempotent validation run. Append-only, idempotency-keyed, and
  no money or reconciliation-status mutation.

## Architecture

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
  __main__.py      CLI (see Commands)
```

### Tools and snapshot inputs

All tools are read-only and run in-process over a `Snapshot`:

| Tool | Purpose | Reuses |
|---|---|---|
| `get_transaction(txn_id)` | Pinned row, status, legs, metadata | snapshot record |
| `fold_settlements(rows)` | Collapse redeliveries, sum instalments, effective date | mirrors `reconcile.fold_settlements` |
| `explain_fee(gross, instrument, merchant, date)` | Exact fee/gst/net, bps, card version, tolerance | `FeeEngine` |
| `list_evidence(txn_id)` | Stable `evidence_ref` rows for citations | snapshot + fee quote |
| `analyze_case(txn_id)` | Variance, tolerance verdict, fallback flags | both tools above |

Every tool result is recorded in `tool_trace` and contributes its integer
values to the allowed-amount set the verifier checks against. The agent does
no arithmetic of its own: a composer that needs a number calls a tool.

Two loaders exist so the same tool layer works on real seed output and on the
hand-labelled fixtures:

- **Console seed JSON** (`console/seed/transactions.json`): the synthetic
  pipeline seed used by the Flutter console. Exceptions in this seed carry no
  `settledPaise`, which the dossier reports honestly as missing evidence.
- **Fixture YAML** (`tests/fixtures/recon_cases.yaml`): the 41 hand-labelled
  cases with webhooks, settlements and expected statuses. Used by
  `make agent-workspace` for a rich local demo and by tests.

`snapshot_id` is a short SHA-256 of the input file. It is displayed in the UI
and stored on every dossier, so a verdict cannot be cited against the wrong
snapshot. `src/agent/iceberg_snapshot.py` adds a read-only Spark-table reader
and YAML exporter (`iceberg-export`) with the same output shape; it is tested
through a fake Spark/DataFrame abstraction because live verification needs a
running Nessie/Trino stack.

## Composers

### Deterministic baseline

`investigator.py` builds a dossier from tool outputs with fixed templates per
status family: matched cases recompute the expected net and say so if the
recomputation conflicts with the published verdict; fee mismatches state the
short/over variance, rate card, bps, GST and tolerance; missing webhook or
bank statement say the leg is absent instead of inventing amounts; currency
mismatches show both declared codes and never convert; reversals are reported
as parked with no debit leg in the settlement schema.

Confidence is `high` only when required legs and fee math agree with the
published status, `medium` when evidence is missing or a fee fallback fired,
and `low` when the recomputation conflicts with the published status. Fallback
risks (unknown instrument, missing rate-card date, NULL currency, absent bank
evidence) surface as unresolved questions, never silently.

### LLM synthesizer (`--llm`)

`llm.py` is an OpenAI-compatible HTTP composer (`httpx`), configured by
`TX_AGENT_LLM_BASE_URL`, `TX_AGENT_LLM_MODEL`, `TX_AGENT_LLM_API_KEY` and
`TX_AGENT_LLM_TIMEOUT_SECONDS` (all declared in `.env.example`; there is no
dotenv autoload, so these must be real environment variables). It sends a
masked payload (`safety.py` masks PAN-like runs and wraps untrusted fields in
`UNTRUSTED_DATA` blocks), demands dossier JSON only at temperature 0 with no
`max_tokens`, allows one repair retry, and accepts the result only if the
verifier passes. Any schema, identity, transport or verifier failure falls
back to the deterministic dossier with the reason recorded in `tool_trace`.

Live-tested against Groq (`https://api.groq.com/openai/v1`, model
`openai/gpt-oss-120b`): `explain --llm` was accepted on attempt 1 with
verification PASSED, and `eval --llm` passed every gate (45/45 verified,
8,375 tokens). Most eval cases fell back because Groq returned HTTP 429 under
the free-tier rate limit, not because the verifier rejected them; accepted
dossiers cost roughly 2,300–3,200 tokens each. Keys are process environment
only — never commit them, never paste them into issues or chat.

The multi-turn LLM tool-planning loop is **not** built; tool choice is fixed
in code and the model only drafts prose over tool output.

## Verifier

Runs before any dossier is shown or stored, fail-closed:

1. **Schema valid:** the dossier parses against the pydantic contract.
2. **Citation validity:** every `evidence_ref` resolves to an evidence row in
   the same snapshot.
3. **Numeric grounding:** every structured `amount_paise` and every currency
   or paise mention in the text must equal an integer a tool returned in this
   run (`₹1,000.00` parses to `100000`). Invented numbers fail.
4. **Policy gates:** no recommendation to set a status to `MATCHED`, no
   currency defaulting, no claim of approval, no action outside the
   allow-list.
5. **Snapshot freshness:** the dossier carries its `snapshot_id`; a stale
   dossier cannot back a proposal.

A failed verification is shown as a failure and the dossier is not treated as
trustworthy.

## Operator workspace

A dark "case desk" web UI (`src/agent/workspace/`, no build step) served by
the loopback-only Python server. Queue with status filters and search, case
header, three-leg evidence timeline, fee-math ledger formatted from integer
paise, dossier with citation chips, and an evidence index for auditing every
claim. Controls that cannot act are not rendered: no chat box, no approval
buttons, no fake charts.

Read-only JSON API (`src/agent/workspace.py`, `127.0.0.1` by default):

| Method | Path | Response |
|---|---|---|
| GET | `/` | workspace static app |
| GET | `/api/summary` | snapshot meta, status counts, open exception count |
| GET | `/api/cases?status=...` | case summaries, filter by status or `ALL` |
| GET | `/api/cases/{txn_id}` | full case, folded settlement, fee quote, evidence, dossier, verification, tool trace |
| GET | `/api/priority?status=...&limit=...` | deterministic priority queue for open or filtered cases |
| GET | `/api/shadow?threshold_bps=...&limit=...` | read-only Fellegi-Sunter shadow link proposals |

Unknown ids return `404` JSON; bad query values return `400`; other methods
return `405` (request bodies are drained before closing so Windows clients do
not race a connection reset). L1/L2 mutations run through the
feature-flagged CLI over the local SQLite store, not this server. CLI output
is ASCII-safe for legacy Windows consoles.

The Flutter console (`console/tx_recon_console/`) carries the same idea in
its deployed surface: a read-only **Review priority** tab backed by Serverpod
`agent.priority(limit:)` and a Dart port of the priority policy
(`deterministic-priority-v1-console`) over console seed rows. It does not
call the loopback server and changes no status or money value.

## Prioritizer and shadow proposals

- **Priority** (`prioritize.py`, policy `deterministic-priority-v1`): scores
  open cases by published-status weight, variance beyond tolerance, and
  dossier confidence; bands `P1`–`P4`, ties broken by transaction id. Advisory
  ordering only — it never changes a status.
- **Shadow ER** (`shadow_er.py`): a self-contained Fellegi-Sunter scorer
  (the `splink` package is not installed) that proposes likely settlement
  links as `REVIEW_SHADOW_LINK` at or above the threshold (default 7000 bps).
  Read-only: no writes to reconciliation tables; storing results is an
  explicit CLI choice into the agent store.

## Agent store

`src/agent/store.py` keeps agent state in a separate SQLite database, never
in the reconciliation tables:

- `agent_runs`: snapshot id, kind, composer, model id, prompt version, tool
  trace, output hash, verifier result, tokens, latency. Append-only via
  UPDATE/DELETE triggers.
- `agent_dossiers`: run id, snapshot id, transaction id, status, confidence,
  composer, dossier JSON, verification result. Append-only; unverified
  dossiers are refused.
- `agent_proposals`: bound to `(tx_id, settlement_row_id, snapshot_id)`;
  routing transition, reason, evidence refs, state
  (`DRAFTED`/`ADOPTED`/`APPROVED`/`REJECTED`/`STALE`), and named human
  maker/checker. Payload fields are immutable, deletes blocked, transitions
  trigger-guarded, maker must differ from checker, and stale snapshots move
  open proposals to `STALE`.
- `agent_feedback`: append-only operator feedback keyed to a run.
- `agent_safe_actions`: append-only queue of allow-listed actions with a
  unique idempotency key, `QUEUED` state, named requester, and a payload that
  rejects money/status fields.

`corrections.journal_correction` accepts optional `agent_run_id` and
`snapshot_id` lineage. A proposal is only a routing packet: approval records
human maker/checker in the agent store and never writes `approved_by` or a
published status. This SQLite store is the local stand-in for a future
production agent schema with a separate database role.

## Commands

```bash
python -m src.agent explain --tx <id> [--llm] [--db runs.sqlite]
python -m src.agent workspace --data <snapshot> --port 8765   # or: make agent-workspace
python -m src.agent record --db runs.sqlite --tx <id>         # or --all-open
python -m src.agent runs --db runs.sqlite
python -m src.agent eval [--llm]                              # or: make agent-eval
python -m src.agent prioritize --data <snapshot>
python -m src.agent shadow --data <snapshot> [--db runs.sqlite]
python -m src.agent iceberg-export --out <path>
# L1 (TX_AGENT_L1_ENABLED=1): propose | proposals | adopt | approve | reject | feedback
# L2 (TX_AGENT_L2_ENABLED=1): act | safe-actions
```

## Evaluation

`src/agent/evals.py` runs the 41 hand-labelled golden cases plus red-team
fixtures (`tests/fixtures/agent_red_team.yaml`: prompt injection in
narration/merchant fields, PAN lookalikes) with hard gates: every dossier
verifies, citations resolve, numeric grounding holds, missing legs are
disclosed, and no policy violations or injection escapes occur.

Live LLM composer quality targets (root-cause accuracy ≥ 95% on the golden
set, key-row recall ≥ 90%, p95 latency < 15 s) are **not yet measured**: the
first Groq eval was rate-limit-bound (HTTP 429 fallbacks, safety gates
45/45). Measuring them needs an unthrottled provider run and operator pilot
feedback. Kill rule stands: any fabricated amount, policy violation,
injection escape, or unexpected status write disables the feature flag and
reopens the eval suite.

## Edge cases, described honestly

- **Regenerated duplicate vs byte-identical redelivery:** the core sums rows
  differing on date/bank ref; byte-identical rows collapse. The agent reports
  which fold happened and never invents a cause.
- **Split instalments:** each row and the total are shown; never called a
  mismatch without the fee comparison.
- **Late webhook after SLA:** the breach record is explained; overwriting a
  terminal record is never suggested.
- **Reversal/chargeback:** parked `EXCEPTION_REVERSAL`, no debit leg in the
  settlement schema; escalate, do not guess net.
- **Currency NULL or differing:** NULL is unknown, never INR; no conversion.
- **Provider/UTR NULL:** insufficient evidence is stated; ids are never
  imputed.
- **Journal poisoning:** prior approvals are claims with provenance, not
  ground truth.

Non-goals stay deterministic in `src/processing`, `src/validation` and
`src/ingestion`: money arithmetic, rate-card selection, idempotency,
currency defaulting, PAN/PCI checks, and journal posting. The agent reads,
explains, investigates, drafts and routes only.

## Limitations and not built

- LLM tool-planning loop: absent. Tool choice is fixed in code; the model
  drafts prose over tool output only.
- Live LLM quality targets: unmeasured (see Evaluation).
- Splink package: not used; shadow ER is a self-contained Fellegi-Sunter
  implementation.
- Live Iceberg verification: the reader/exporter is tested via a fake
  Spark/DataFrame abstraction; end-to-end validation needs a running
  Nessie/Trino stack (Docker Desktop + `docker compose up -d`).
- Production agent tables and database role: not provisioned; local SQLite
  is the current store.
- Console priority policy: a simplified Dart port without raw
  settlement-fold or currency-conflict signals, hence its own policy id.

Tests under `tests/agent/` cover loaders, fold logic, dossier cases,
verifier rejection paths, API responses, store append-only behaviour,
proposals/maker-checker, safe actions, priority, shadow ER, Iceberg export,
safety masking, LLM fallback paths, and the eval gates.

<!-- expansion-2026-docs -->
## Visual map

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
flowchart TB
  accTitle: Agent investigation flow
  accDescr: Deterministic tools feed a composer whose output must pass the verifier before anyone sees it
    SNAP["Pinned snapshot<br/>snapshot_id"] --> TOOLS["ReconTools<br/>allow-listed reads only"]
    TOOLS --> BASE["Deterministic composer<br/>baseline dossier"]
    TOOLS --> LLM["LLM synthesizer<br/>behind --llm flag"]
    BASE --> VER["Verifier<br/>evidence refs, amounts, no status advice"]
    LLM --> VER
    VER -->|pass| OUT["Dossier<br/>workspace, CLI, store"]
    VER -->|fail| FALL["Deterministic fallback<br/>trace records why"]
    OUT --> PRI["Prioritizer + shadow<br/>read-only ordering"]
    OUT --> L1["L1 proposals<br/>maker then checker"]
```

### Reading the autonomy boundary

- L0 investigator is read-only: it explains one transaction and never writes
  reconciliation status or money.
- L1 drafting exists behind `TX_AGENT_L1_ENABLED` (off by default). A named
  human maker adopts a proposal and a different named checker approves it;
  stale snapshots invalidate drafts instead of approving them.
- L2 safe actions exist behind `TX_AGENT_L2_ENABLED` (off by default) and are
  limited to requests such as opening a ticket or enqueueing idempotent
  validation. They are append-only and never carry money or status.
- The LLM composer was live-tested against Groq `openai/gpt-oss-120b`:
  `eval --llm` passed all safety gates at 45/45 verified, while most cases
  fell back to deterministic output under HTTP 429 rate limiting. Quality
  targets remain unmeasured until an unthrottled run.
- The Flutter console tab mirrors only the prioritizer, under the honest
  policy id `deterministic-priority-v1-console`.
