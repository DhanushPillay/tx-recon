# tx-recon — CodeStorm 2026 submission notes

tx-recon is a payment reconciliation lakehouse. It proves, per transaction,
whether the money a gateway says it collected, the payout a provider says it
settled, and the credit a bank statement shows actually agree — in integer
paise, with the fee math checked to the paisa.

- Live console (Serverpod Cloud): https://tx-recon.serverpod.space/
- Repository: this repo (`console/` holds the deployed app)

## What runs where

| Piece | Runtime | Purpose |
| :--- | :--- | :--- |
| Lakehouse pipeline | Docker Compose: Spark, Iceberg, Nessie, Trino, Redpanda, MinIO | Three-leg ingestion, validation, reconciliation MERGE, gated WAP publish, BI mart (`nessie.db.fact_reconciliation`) |
| Console server | Serverpod Cloud (Dart) | Dashboard, exception queue, read-only review priority, maker-checker approvals, demo reconciliation endpoint |
| Console web app | Flutter web, served by the Serverpod server | The screens judges use |

The console does not re-run the lakehouse. It displays a synthetic pipeline
run exported by `scripts/export_console_seed.py`, and its demo endpoint
re-runs the pipeline's own fee math and classification rules in Dart against
an uploaded settlement CSV. The Dart fee math is pinned to the Python engine
by a differential fixture (`console/fixtures/fee_cases.json`, generated from
`FeeEngine`); the two implementations cannot drift silently.

## How reconciliation works

Three independent legs per transaction:

1. **Gateway webhooks** — what was collected (amount, instrument, merchant).
2. **Provider settlement files** (Razorpay, Cashfree, PayU, UPI/NPCI) — what
   the provider will pay out, with provider batch identity and per-provider
   lag windows so cut-offs do not create false exceptions.
3. **MT940 bank statements** — independent evidence the money arrived. When
   this leg runs, a `MATCHED` row needs bank evidence; a gateway-consistent
   error can no longer look matched.

Every write lands on a WAP branch (`ingest/YYYY-MM-DD`). Readers see `main`
only after match-rate and residual gates pass; a failed gate drops the
branch. Merges are idempotent, so re-runs converge instead of duplicating.

Settled amounts are checked against exact integer fee math from a versioned
rate card (effective dates, per-instrument and per-merchant rates):

```text
fee_before_gst = (amount_paise * mdr_bps + 5000) // 10000
gst            = (fee_before_gst * gst_bps + 5000) // 10000
net            = amount - fee_before_gst - gst
```

Example: 100000 paise at 200 bps MDR and 18% GST gives fee 2000, GST 360,
net 97640 paise. Tolerance comes from the rate card (`tolerance_paise`,
default 1). Statuses are fixed vocabulary: `MATCHED`,
`EXCEPTION_FEE_MISMATCH`, `EXCEPTION_MISSING_WEBHOOK`,
`EXCEPTION_MISSING_BANK_STATEMENT`, `EXCEPTION_DUPLICATE_SETTLEMENT`,
`EXCEPTION_DUPLICATE_WEBHOOK`, `EXCEPTION_INVALID`,
`EXCEPTION_CURRENCY_MISMATCH`, `EXCEPTION_LATE_UNRESOLVED`,
`EXCEPTION_REVERSAL`, `PENDING_RECONCILIATION` (definitions in
`docs/DATA_DICTIONARY.md`).

Corrections go through a maker-checker journal: an approval needs a reason
and an approver, and the log is append-only. The console's approve action
mirrors this — it writes the audit row, never silently changes a status.

## Evidence

- 41-case hand-labelled answer key (`tests/fixtures/recon_cases.yaml`).
- 10k sample-mix gate and a 12.6M-row real-data benchmark: 87.97%
  end-to-end match mix by design (~10% injected exceptions), ~5 min wall
  for validate + MERGE + mart. Full tables in `docs/BENCHMARKS.md` and
  `docs/REAL_DATA.md`; only aggregate counts are published for real data.
- CI: unit + integration suites, 90% coverage floor, `pip-audit`, secret
  scanning.
- AI investigator agent (local Python): read-only workspace
  (`make agent-workspace`), verifier-gated dossiers with deterministic
  fallback, deterministic review priority, and feature-flagged maker-checker
  proposals. The LLM composer was live-tested against Groq with all eval
  safety gates passing (45/45 verified; most cases fell back on provider
  HTTP 429 rate limits). Details and limitations: `docs/AI_AGENT.md`.

## Demo (live console)

1. **Dashboard** — match rate (matched / matched + exceptions, pending
   excluded), matched and exception counts, residual paise still unexplained.
2. **Exceptions** — filter by status, open a transaction, read the fee
   breakdown, approve with a reason for the audit log.
3. **Review priority** — advisory `P1`-`P4` ordering of open console rows by
   deterministic status, variance and confidence points. Read-only: no status
   or money value changes.
4. **Demo recon** — paste a settlement CSV (columns `transaction_id`,
   `settled_amount_paise`, `currency` required; paise integers or decimal
   rupees), or press *Load sample*. The sample contains one clean match and
   one unknown transaction, which lands as `EXCEPTION_MISSING_WEBHOOK`.
5. **About this project** — a plain-English explainer page: the problem, the
   seven reconciliation steps, the lakehouse stack, the AI investigator
   agent, and the numbers (and honest limits) behind the demo.
6. **Benchmarks** — the measured numbers as bar diagrams: match rates by
   denominator, validation and Kafka throughput, Iceberg MERGE times, and
   the regression gate thresholds.

Seed and demo data are synthetic, generated by the benchmark generator
(`scripts/run_benchmark.py`) and reconciled by the real pipeline. No
third-party row-level data is redistributed (see `LICENSE`).

## Run it locally

```bash
docker compose up -d            # lakehouse services
python -m src.pipeline --date YYYY-MM-DD
cd console/tx_recon_console/tx_recon_console_server
dart bin/main.dart --mode development --apply-migrations
# console web app at http://localhost:8082 (embedded Postgres, no Docker needed)
```

Starter-tier Serverpod Cloud sleeps after ~5 minutes idle and takes 4-6s to
wake; the first request after idle is slow, not broken.

<!-- expansion-2026-docs -->
## Demo flow

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
flowchart LR
  accTitle: Submission demo flow
  accDescr: Lakehouse proves scale locally while the console shows the same logic on synthetic seed data
    LAKE["Lakehouse locally<br/>12.6M rows, 87.97 percent"] --> EVID["Evidence<br/>BENCHMARKS + REAL_DATA"]
    CONS["Flutter console<br/>synthetic seed"] --> DASH["Dashboard<br/>KPIs live"]
    DASH --> EXC["Exceptions<br/>maker-checker approve"]
    EXC --> PRI["Review priority<br/>deterministic ranking"]
    PRI --> DEMO["Demo recon<br/>paste a settlement CSV"]
```

### Talking points that survive questions

- The console never runs the pipeline. It displays a synthetic seed and
  re-runs the same fee math in Dart, parity-pinned to the Python engine.
  Row-level upstream data stays out of every published artifact.
- Maker-checker in the console writes an audit log row only; it never
  changes a transaction status. That mirrors the lakehouse rule: humans
  approve, code reconciles, and the two never share a write path.
- Worked example for judges: Rs.1000 (100000 paise) at 2% MDR plus 18% GST
  on the fee nets 97640 paise. One formula, integer paise, both languages.
- The hosted console is on the Serverpod starter plan and scales to zero:
  warm it once before a live demo so the first request is not a 4-6s wake.
- The agent evidence bullet is new: verifier-gated dossiers, 45/45 verified
  under live Groq evaluation, with HTTP 429 fallbacks stated openly.
