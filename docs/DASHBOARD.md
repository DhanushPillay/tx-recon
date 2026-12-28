# Dashboard tour

Metabase (`http://localhost:3001/dashboard/2`) over Trino (`nessie.db`) over the
Iceberg `webhooks` table. Layout is a 24-column grid: a 6-card KPI strip on row 0,
then rolling-90-day match rate + exception mix, merchant risk + instrument quality,
monthly volume, and a top-exceptions / DLQ worklist (see `LAYOUT` in
`scripts/refresh_dashboard.py`).

> Dashboard data comes from the real-data 12M run: 12,635,227 deduped settlement
> rows, MATCHED 11,115,704 (87.97% end-to-end, 92.60% joined), 887,543 fee
> mismatches, 631,980 late-unresolved orphans. See `docs/REAL_DATA.md`.
> The 89.98% in older docs is `recon_accuracy.py` loader-plan arithmetic
> over the same files, not this pipeline count — see `docs/BENCHMARKS.md`,
> "Which denominator".
> Screenshots in `docs/img/dash-*.png` are taken from this dashboard over the
> 12M run above; re-shoot after `scripts/refresh_dashboard.py` if card SQL changes.

Open it: `docker compose up -d` → run a batch
(`python -m src.pipeline --date 2026-10-09`) → Metabase → Trino database
(host `trino`, port `8080`, catalog `nessie`, schema `db`). Every card is a
native query that runs live on each load — no cached results, so the numbers
always match the tables. Card SQL is synced from `sql/questions/` by
`python scripts/refresh_dashboard.py` (needs `METABASE_URL`/`METABASE_USER`/
`METABASE_PASSWORD`/`METABASE_DB_ID` in `.env`; re-run it after editing any
question file). Trino is exposed on host port **8082** (8080 is taken by
NVIDIA Broadcast).

Cards name the Trino catalog explicitly (`nessie.db.webhooks`) because that is
what `trino/catalog/nessie.properties` is called. `TABLE_PREFIX=glue` moves the
tables the pipeline writes and nothing else, so a Glue deployment has to rename
the Trino catalog as well; a contract test fails if the questions and the
catalog files disagree.

## KPI strip

Six headline scalars, the first things to check each morning:

- **Match rate** ([kpi_match_rate.sql](../sql/questions/kpi_match_rate.sql)) —
  share of rows MATCHED (target 85%).
- **Gross volume** ([kpi_volume_rupees.sql](../sql/questions/kpi_volume_rupees.sql)) —
  total reconciled volume in rupees.
- **At risk** ([kpi_at_risk_rupees.sql](../sql/questions/kpi_at_risk_rupees.sql)) —
  rupees sitting in non-MATCHED rows.
- **Exceptions** ([kpi_exception_count.sql](../sql/questions/kpi_exception_count.sql)) —
  count of non-MATCHED rows.
- **DLQ depth** ([dlq_depth.sql](../sql/questions/dlq_depth.sql)) — rows in
  `webhooks_dlq` (poison/corrupt webhook traffic).
- **Data through** ([kpi_data_through.sql](../sql/questions/kpi_data_through.sql)) —
  latest event date in the table.

## Match rate (rolling 90 days)

Line chart of daily match rate over the last 90 days of the dataset
([daily_match_rate.sql](../sql/questions/daily_match_rate.sql)) with an 85% goal
line. A sustained dip below the line is a real regression, not noise.

## Exception mix

Donut of reconciliation status groups
([exception_mix.sql](../sql/questions/exception_mix.sql)): Matched, Fee mismatch,
Missing webhook, Other exception. On the 12M mix this reads ~88% Matched,
~7% Fee mismatch, ~5% Missing webhook.

## Top merchants by at-risk value

Horizontal bar, worst first
([merchant_risk.sql](../sql/questions/merchant_risk.sql)). One merchant usually
dominates, which points at their settlement file or negotiated rate card rather
than a systemic bug.

## Match rate by instrument

Bar chart sorted ascending with an 85% goal line
([instrument_quality.sql](../sql/questions/instrument_quality.sql)). Shows which
instrument type is dragging the overall rate.

## Monthly volume

Stacked bar of matched vs exception volume by month
([volume_trend.sql](../sql/questions/volume_trend.sql)) — the long view of the
dataset (Jan 2010 – Oct 2019).

## Top exceptions

Worklist of the 20 highest-value non-MATCHED rows
([top_exceptions.sql](../sql/questions/top_exceptions.sql)).

## Recent DLQ

The 20 most recent DLQ rows
([dlq_recent.sql](../sql/questions/dlq_recent.sql)); empty on a clean run.

<!-- expansion-2026-docs -->
## Query path

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
flowchart LR
  accTitle: Dashboard data path
  accDescr: Metabase reads the BI mart through Trino over the curated reconciliation table
    ICE["nessie.db.webhooks<br/>+ BI mart"] --> TRI["Trino<br/>host port 8082"]
    TRI --> MET["Metabase<br/>dashboard tour"]
    MET --> KPI["KPI strip<br/>6 cards"]
    MET --> MIX["Exception mix<br/>90-day match rate"]
    MET --> RISK["Merchant risk<br/>instrument quality"]
    MET --> DLQ["Recent DLQ<br/>latest 20 rows"]
```

### Reading the tour like an operator

- Start at the KPI strip: the 12M-run anchors are 11,115,704 matched,
  887,543 fee mismatches, and 631,980 late orphans.
- The rolling 90-day match rate shows drift; a sudden step down usually
  means a rate-card or provider-batch change, not a matcher bug.
- Exception mix by status tells you which door to knock on: fee mismatch is
  a pricing conversation, missing bank statement is an evidence conversation.
- Top merchants by at-risk value and match rate by instrument narrow the
  blast radius before anyone opens raw rows.
- Monthly volume separates growth from breakage, and the top-exceptions
  table (20 rows) is the hand-off list for the review queue.
- Inside Docker, Trino is `trino:8080`; from the host it is port 8082.
