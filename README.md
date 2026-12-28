<div align="center">

<img src="assets/logo.svg" alt="tx-recon logo" width="500"/>

# Transaction Reconciliation

Local lakehouse pipeline that matches payment gateway webhooks against bank settlement files.

[![CI](https://github.com/DhanushPillay/tx-recon/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/DhanushPillay/tx-recon/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/DhanushPillay/tx-recon/branch/main/graph/badge.svg)](https://codecov.io/gh/DhanushPillay/tx-recon)
[![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org)

</div>

## What this is

A pipeline that solves one problem: the gateway says it collected Rs.X, the bank says it settled Rs.Y, and the difference should equal the fee (MDR + GST). If it does not, something needs investigation.

**The problem in numbers:** every online payment creates two records, the gateway's webhook ("we collected Rs.1,000") and the bank's settlement file days later ("we settled Rs.976.40"). The gap is the Merchant Discount Rate (MDR, the gateway's cut) plus GST on that fee. Finance teams match these by hand to catch overcharging and delayed closes.

**How tx-recon works:** it streams webhooks into an Iceberg table, validates the daily settlement CSV, and joins the two with an Iceberg MERGE that marks each payment as MATCHED, EXCEPTION_FEE_MISMATCH, or EXCEPTION_MISSING_WEBHOOK.

## Worked example

A Rs.1,000 (100,000 paise) credit card payment at the default rate:

```
fee_before_gst = (100000 * 200 + 5000) // 10000 = 2000   (Rs.20, 2% MDR)
gst_paise      = (2000 * 1800 + 5000) // 10000   = 360    (Rs.3.60, 18% GST on fee)
net_paise      = 100000 - 2360                     = 97640  (Rs.976.40)
```

If the settlement file says Rs.976.40, the transaction is `MATCHED`. If it says Rs.970.00, it is `EXCEPTION_FEE_MISMATCH`. If there is no webhook for that transaction, it is `EXCEPTION_MISSING_WEBHOOK`.

## How it works

[![Architecture: three legs, one table, one publish gate](docs/fig/architecture.svg)](docs/ARCHITECTURE.md)

Two writers and one evidence leg converge on one table. The streaming lane decodes webhooks, deduplicates them, refuses a batch when the producer's schema id drifts, and parks undecodable rows in a DLQ. The daily batch validates the settlement file, opens a WAP branch, runs the MERGE, ages unresolved rows, and publishes to `main` only when the match-rate and residual gates pass. A failed gate drops the branch.

Gateway webhooks say what was collected, settlement files say what the provider will pay out, and MT940 bank statements provide independent evidence that the money actually arrived. Without the bank leg, a gateway-consistent error can look `MATCHED` and still be wrong.

Every batch is a branch. Writes land on `ingest/YYYY-MM-DD`; readers only see `main` after the gate passes. All merges are idempotent, so re-runs converge instead of duplicating. Bucket partitioning keeps both sides of the MERGE join in the same bucket.

`RECONCILIATION_STATUS`: `MATCHED`, `EXCEPTION_FEE_MISMATCH`, `EXCEPTION_MISSING_WEBHOOK`, `EXCEPTION_MISSING_BANK_STATEMENT`, `EXCEPTION_DUPLICATE_SETTLEMENT`, `EXCEPTION_DUPLICATE_WEBHOOK`, `EXCEPTION_INVALID`, `EXCEPTION_CURRENCY_MISMATCH`, `EXCEPTION_LATE_UNRESOLVED`, `EXCEPTION_REVERSAL`, `PENDING_RECONCILIATION`. What each one means is in [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md).

Single node (0$): `SPARK_MODE=local` runs Spark on `local[*]` with MinIO, Nessie, Redpanda, and Trino in Docker. LocalStack Terraform proves the cloud IaC without a bill; the same code deploys to S3 + Glue, KMS, and lifecycle policies.

Full architecture: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Quickstart

```bash
cp .env.example .env          # ships working local MinIO credentials
docker compose up -d          # redpanda, minio, nessie, trino, metabase
pip install -e ".[dev]"
python -m src.pipeline --date 2026-09-04
```

Then query the reconciled table via Trino (`http://localhost:8082`) or Metabase (`http://localhost:3001`, add Trino: host `trino`, port `8080`, catalog `nessie`, schema `db`). Full setup and the complete command list: [docs/LOCAL_SETUP.md](docs/LOCAL_SETUP.md#make-targets).

## Configuration

Every knob is declared in [.env.example](.env.example) with a comment saying what it does and what breaks when it is wrong. A contract test fails if the code reads a variable that file does not declare, so a knob added to the code cannot ship undocumented.

## What it handles

- **Exact fee math.** Integer-only paise arithmetic, versioned rate cards with effective dates, per-merchant overrides, and a differential test that proves the Python and Spark SQL implementations agree across the full instrument × merchant × date × amount grid.
- **Three independent legs.** Gateway webhooks, provider settlement files (Razorpay, Cashfree, PayU), and MT940 bank statements. When the third leg runs, a `MATCHED` row needs independent bank evidence.
- **Provider batch identity.** Reconcile by provider batch rather than calendar date, with per-provider lag and one global late-SLA threshold, so cut-offs do not create false missing-webhook exceptions.
- **Fail-closed ingestion.** Streaming dedup, schema-id drift detection, a supervised restart loop, and a DLQ for rows that cannot be decoded.
- **Validation before Spark.** Pandera contracts, quarantine, an issuer-prefixed Luhn PAN guard, and a content-hash file registry.
- **Gated publishing.** WAP branches, match-rate and residual SLO gates, and idempotent MERGEs that make re-runs converge.
- **Maker-checker corrections.** An append-only journal; DLQ replay requires a reason and an approver.
- **Verified AI investigator.** A read-only agent explains any verdict with cited evidence — amounts only from tool output, every dossier verifier-gated — ranks the review queue deterministically, and drafts maker-checker proposals behind feature flags. It never writes money or reconciliation status.
- **Evidence, not vibes.** A 41-case hand-labelled answer key, a 10k sample-mix gate, and a 12.6M-row real-data benchmark.

## Results

### Dashboard

Trino serves the reconciled Iceberg tables; Metabase visualizes them. The mart is ready for BI queries.

```sql
SELECT reconciliation_status, COUNT(*), SUM(amount_paise) / 100.0 AS rupees
FROM nessie.db.webhooks
GROUP BY reconciliation_status;
```

![Dashboard KPI row](docs/img/dash-kpi-row.png)
![Match rate by status](docs/img/dash-pie.png)

Full tour of all 11 cards: [docs/DASHBOARD.md](docs/DASHBOARD.md).

### Benchmarks

Measured on real data: [thiru1711/Financial_Transactions](https://huggingface.co/datasets/thiru1711/Financial_Transactions)
(13,305,915 card transactions) on 9 Oct 2026. Method, repro commands, and full tables: [docs/REAL_DATA.md](docs/REAL_DATA.md).

| Suite | Result |
| :--- | :--- |
| Iceberg MERGE (single-node, 8g driver, 128 shuffles ≥5M) | 1M 50% **11.21s**, 5M 50% **19.81s**, 12M 50% **34.32s** (10%: 3.09 / 12.0 / 18.69s; bench slices ~94.7% due to tx-ordered sampling; full-run end-to-end 87.97% — see below) |
| Validation, 12.9M rows | polars **7.07M** / manual 2.93M / pandera 1.24M / pydantic 132k rows/sec |
| Kafka producer (real ~150B records, acks=all, lz4) | **224,237 msgs/sec**; serial p50 0.75ms, p99 2.82ms |
| Streaming ingestion (Kafka → Iceberg, 16 partitions) | **12,832 rows/sec** sustained over 120s |
| Full-run mix, 12.6M rows | **87.97%** end-to-end (92.60% joined, mix gate ≥85%) |
| End-to-end batch (12.6M rows: validate + MERGE + mart) | **~5 min wall** (173s validate, 105s MERGE, 87.97% end-to-end) |

The loader injects ~10% exceptions by design (health gate ≥ 85%): bench slices show ~94.7% joined on tx-ordered slices, while the full 12.6M pipeline run reports **87.97%** end-to-end (11,115,704 / 12,635,227; 92.60% joined) — both are the mix working, not matcher error. A third figure, 89.98%, circulates in older docs: it is the `recon_accuracy.py` loader-plan arithmetic over the same files (latest-wins dedup), not a pipeline result — the pipeline folds duplicate settlements by summing them, which moves ~253k rows of the 2% duplicate bucket into fee mismatch and lands at 87.97%. The artifact behind every figure, including the ones that no longer have one, is recorded in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## AI investigator agent

`src/agent/` is a read-only investigator for one transaction at a time: deterministic tools quote the fee engine and the snapshot rows, a composer (deterministic by default, LLM behind `--llm`) writes the dossier, and a verifier rejects anything with invented amounts, unresolved citations, or a status-change recommendation. The operator workspace is loopback-only GET with no write endpoints.

```bash
python -m src.agent explain --tx d_upi_fee          # deterministic dossier
python -m src.agent explain --tx d_upi_fee --llm    # LLM-composed, verifier-gated
python -m src.agent prioritize --data <snapshot>    # deterministic P1-P4 review order
python -m src.agent shadow --data <snapshot>        # read-only shadow link proposals
```

`make agent-workspace` serves the local UI and JSON API (including `/api/priority` and `/api/shadow`); `make agent-eval` runs the golden + red-team gates. Flag-gated extras, both off by default (`TX_AGENT_L1_ENABLED`, `TX_AGENT_L2_ENABLED` in `.env.example`): L1 proposal drafting with a named-human maker and a different named checker, stale-snapshot invalidation, and L2 allow-listed safe-action requests (open ticket, request missing bank file, enqueue idempotent validation) that are append-only and never touch money or status. The Flutter console mirrors the prioritizer in its read-only Review priority tab.

The LLM path is OpenAI-compatible (`TX_AGENT_LLM_BASE_URL`, `TX_AGENT_LLM_MODEL`, `TX_AGENT_LLM_API_KEY`, `TX_AGENT_LLM_TIMEOUT_SECONDS`) and was live-tested against Groq (`openai/gpt-oss-120b`): `eval --llm` passed every safety gate at 45/45 verified. Most cases fell back to the deterministic dossier because Groq returned HTTP 429 under its free-tier rate limit — accepted dossiers cost roughly 2,300–3,200 tokens each — so live quality targets still need an unthrottled run to measure. Design, data model, and honest limitations: [docs/AI_AGENT.md](docs/AI_AGENT.md).

## Status

Shipped: gated WAP batches with match-rate and late-SLA enforcement, the bank third leg, DLQ replay with maker-checker, PAN guard and file registry, provider-normalized settlements, the BI mart, a 12.6M-row scale proof, and the read-only AI investigator agent with operator workspace, deterministic prioritizer, shadow proposals, and console review-priority tab. CI blocks on unit and integration suites, coverage floors, `pip-audit` against a reviewed baseline, secret scanning, and Terraform checks.

Not built: Kubernetes manifests (Compose is the supported deployment path) and the agent's LLM tool-planning loop; the synthesizer behind `--llm` plus the deterministic tools cover the current slice.

Security and secret handling: [SECURITY.md](SECURITY.md).

## Paper and benchmark pack

The synthetic payment-reconciliation benchmark pack (generator, offline scorer, and one clean sample dataset) is archived on Zenodo: https://doi.org/10.5281/zenodo.25084938 (concept DOI https://doi.org/10.5281/zenodo.25084937, which resolves to the latest version). The paper itself is in preparation for arXiv (cs.DB). The archived pack is synthetic only and contains no third party row level data.

## License

CC BY 4.0 — see [LICENSE](LICENSE). Original code, docs, figures
(`docs/fig/`) and aggregate metrics are yours to share/adapt with
attribution. Excluded: third-party-derived data files
(`data/real_thiru_full_*`, `data/samples/real_10k_*`,
`data/settlement_*.csv`, `data/curated_*.csv`) — unlicensed upstream,
never redistributed (see `SECURITY.md`); only aggregate counts are published.

<!-- expansion-2026-docs -->
## Visual map

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
  accTitle: tx-recon end to end
  accDescr: Three legs stream into one Iceberg table behind a publish gate, then serve the dashboard, console, and agent workspace
flowchart TB
    WH["Gateway webhooks<br/>Redpanda stream"] --> WAP["WAP branch + validation<br/>PAN guard, file registry"]
    ST["Settlement CSVs<br/>provider batches"] --> WAP
    BK["Bank MT940<br/>third leg"] --> WAP
    WAP -->|gate passes| WH_T["nessie.db.webhooks<br/>bucket 16 by transaction"]
    WAP -.->|gate fails| Q["Quarantine / DLQ<br/>never reaches main"]
    WH_T --> MERGE["Idempotent MERGE<br/>FeeEngine in integer paise"]
    MERGE --> STAT["11 statuses<br/>MATCHED or EXCEPTION_*"]
    STAT --> MART["BI mart + Trino<br/>Metabase dashboard"]
    STAT --> CON["Flutter console<br/>seeded synthetic view"]
    STAT --> AG["AI investigator<br/>read-only dossiers, verifier-gated"]
```

### How to read this repository in one sitting

1. Start with the worked example above: Rs.1000 is 100000 paise, fee 2000 plus
   GST 360 leaves a net of 97640 paise. Every money value in the repo follows
   that integer-paise rule.
2. Read `docs/ARCHITECTURE.md` for the pipeline, MERGE outcomes, and WAP gate.
3. Read `docs/BENCHMARKS.md` before quoting any number. It separates the
   94.63% sample-mix arithmetic (8813/500/492 on 9805), the 87.97%
   end-to-end pipeline result on 12.6M rows, and the 41 hand-labelled cases.
4. Read `docs/AI_AGENT.md` for the investigator agent: deterministic tools,
   verifier-gated LLM composition, prioritizer, shadow proposals, and the
   maker-checker store.
5. Use `docs/LOCAL_SETUP.md` to run anything locally and `docs/RUNBOOK.md`
   when something fails. Security posture and known gaps live in
   `SECURITY.md`; nothing there should be skipped before a shared deployment.
