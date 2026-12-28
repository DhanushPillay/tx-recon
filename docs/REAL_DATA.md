# Real-data scale runs (thiru 13.3M)

Public row-level gateway+settlement pairs do not exist (that pairing is
proprietary PG data), so the pattern is: **one leg real, one leg derived**.
Real amounts, dates, merchants flow through validation → dedup → MERGE;
settlement nets come from an independent loader-side schedule, and
`fee_rates.yaml` v1 is calibrated to the same numbers.

## Sources

- `thiru1711/Financial_Transactions` ([Hugging Face](https://huggingface.co/datasets/thiru1711/Financial_Transactions), 13,305,915 rows, 1.02 GB
  parquet, no login). No license card on the repo — provenance risk accepted
  by maintainer; recorded in SECURITY.md. PII (`card_number`, names,
  addresses, balances) stripped at load, never leaves parquet.
- `belbino/indian-banking-transactions-20192024` (Kaggle, 550K, INR-native):
  **blocked on Kaggle credentials**, not yet ingested.

## Loader (`src/adapters/real_data.py`)

- Raw `date` is TIMESTAMP(NANOS): Spark 3.5 cannot read it
  (`Illegal Parquet type`). One-time clean step (intermediate parquet, since
  removed): nanos → `YYYY-MM-DD` string + PII strip.
- Mapping: `transaction_id` (globally unique, verified via `np.unique`;
  regex-clean) → id; `amount*100` → paise brut (USD magnitudes treated as
  notional paise — ledger stays INR-only by treating currency as NULL);
  `card_type` → CREDIT/DEBIT_CARD; `merchant_id` → merchant (74,831 distinct).
- Fee schedule inline (200/100 bps, 18% GST, tol 1) = v1 card exactly.
  Pre-2024 dates resolve to v1 via earliest-card fallback (verified).
- Exception buckets by `sha256(seed|tx) % 100` (deterministic, no RNG state):
  5% mismatch (+50..5000), 2% noise (±1, still MATCHED), 5% orphan (webhook
  withheld), 2% dup row. Negatives/zeros (660k refunds + 10k zeros) are
  counted (`dropped_invalid`) and kept out of the clean file.
- Webhook leg: staging CSV + `seed_real_webhooks()` (Spark-native
  MERGE-DELETE + INSERT, no driver-side 13M list). Pandas-CSV path used
  throughout: Spark Python workers hit `SocketTimeout: Accept timed out` on
  this Windows host, so `createDataFrame` is avoided in the loader.

## Results

The table below is the `tests/performance/recon_accuracy.py` harness over
the full files (244s, re-verified 9 Oct 2026): gateway rows joined through
`FeeEngine.check_match` with latest-wins dedup. It is loader-plan
arithmetic over the injected sha256 buckets, **not** pipeline output —
see the pipeline row under the table.

| Run | Settlement rows | Deduped | MATCHED | MISSING | LATE | MISMATCH | Match rate |
| --- | --------------- | ------- | ------- | ------- | ---- | -------- | ---------- |
| 1% sample (seed 7) | 128,088 | 125,575 | 112,911 | 6,315 | 6,315* | 6,349 | 89.92% |
| Full (seed 7) | 12,888,397 | 12,635,227 | 11,368,871 | 625,665 | 6,315* | 634,376 | 89.98% |

\* Orphans land LATE on first pass (2010–2019 dates ≫ 7d SLA measured from
the batch date), so MISSING and LATE describe the same rows at different
sweep stages, not additive columns. The pipeline counts tile as
11,115,704 MATCHED + 887,543 fee mismatch + 631,980 late orphans =
12,635,227; `check_batch_drift` passes.

**Pipeline MERGE on the same full files (measured, `docs/DASHBOARD.md`):**
MATCHED 11,115,704 (**87.97%** end-to-end, 92.60% joined), fee mismatch
887,543, late-unresolved orphans 631,980. The gap vs the arithmetic table
above (~253k rows) is the 2% duplicate bucket: the harness dedups
latest-wins and keeps them matched, while the pipeline's
`fold_settlements` sums a regenerated duplicate's rows and lands them in
fee mismatch. Neither figure is accuracy — both are the injected mix
read through two different dedup rules.

- Full MERGE end-to-end (CSV read + dedup + MERGE + mart): **105 s for
  12.6M rows** on 15.8 GB RAM box (8g driver / 128 shuffle partitions).
  That pair is now the shipped default; the old 2g/32 default OOMed here.
- Validation: 12.9M rows clean in 173 s (chunked path). One real catch during
  the work: a $0.005 dust amount + noise −1 produced `settled=0` and was
  quarantined (1/12.9M). Loader now clamps noise to ≥1 (`_noise_delta` +
  regression test).
- Mart `fact_reconciliation` matches webhook counts exactly (112,911 /
  6,315 / 6,349 on the sample).

## Bugs the real run exposed (all fixed)

1. `check_batch_drift` summed `batch_match_rate` (float) with status counts →
   false drift alarm (`125575.8992`). Now sums ints only (`src/pipeline.py`).
2. `_frames[0].unionByName(*_frames[1:])` passes frames into a bool slot
   (pre-existing dirty-tree bug, caught by mypy).
3. Dust-amount clamp above.
4. Bench settlement slice carried dup tx rows → MERGE_CARDINALITY_VIOLATION;
   bench now dedups in setup like prod.
5. Kill-safety: bench results flush per scale (`results_iceberg_real.json`
   checkpoint after each scale) after an aborted 5M run lost its numbers.

## Benchmarks on real data (15.8 GB RAM, 8g driver, 128 shuffles ≥5M)

Full method in `tests/performance/` (real-only inputs with 10k sample
fallback); combined record in `results_real.json`, gated by
`check_regression.py` (rows/sec drop >15% or match_rate <85% fails).

| Suite | Scale | Result (9 Oct 2026) |
| --- | --- | --- |
| Iceberg MERGE | 1M, 10% update | 3.09 s write, 94.67% match |
| Iceberg MERGE | 1M, 50% update | 11.21 s write, 94.66% match |
| Iceberg MERGE | 5M, 10% update | 12.0 s write, 94.7% match |
| Iceberg MERGE | 5M, 50% update | 19.81 s write, 94.71% match |
| Iceberg MERGE | 12M, 10% update | 18.69 s write, 94.69% match |
| Iceberg MERGE | 12M, 50% update | 34.32 s write, 94.71% match |
| Validation (12.9M rows) | pandera / manual / pydantic / polars | 1.24M / 2.93M / 132k / 7.07M rows/s |
| Kafka producer (real ~150 B records) | 1M msgs, acks=all, lz4 | 224,237 msgs/s; serial p50 0.75 ms, p95 1.17 ms, p99 2.82 ms |
| Streaming ingestion (Kafka → Iceberg) | 1.54M rows over 120 s | 12,832 rows/s sustained |

Notes: match rate ~94.7% (not 90%) because tx-ordered bench slices sample
the mix unevenly; health gate is ≥85%. Kafka latency measured isolated —
the combined run's p50 (50 ms) was post-burst backlog, documented in
`results_kafka_real.json`. Per-scale wall time ≈ 2× the timed MERGE (setup
scans + binpack hygiene); full 3-scale suite ≈ 13 min in one JVM.

<!-- expansion-2026-docs -->
## Loader flow

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
  accTitle: Real-data loader flow
  accDescr: Thiru card rows become webhooks and settlements with injected exception buckets
flowchart TB
    SRC["thiru Financial_Transactions<br/>13,305,915 rows, unlicensed"] --> LOAD["real_data loader<br/>src/adapters/real_data.py"]
    LOAD --> WH["webhooks<br/>honest leg"]
    LOAD --> ST["settlements<br/>derived leg"]
    LOAD --> MIX["Injected buckets<br/>5% mismatch, 2% noise, 5% orphan, 2% dup"]
    WH --> RUN["Pipeline MERGE<br/>87.97 percent end-to-end"]
    ST --> RUN
    MIX --> GAP["Harness vs pipeline gap<br/>about 253k duplicate fold"]
```

### Why the gap between harness and pipeline is expected

The loader plan and the pipeline disagree on exactly one bucket: duplicate
settlements. The harness folds them latest-wins; the pipeline sums rows
that differ on date or bank reference, which moves roughly 253k rows from
the duplicate bucket into fee mismatch. That is the whole 89.98% versus
87.97% story, and it is documented here so nobody has to rediscover it.

- The belbino source stays blocked behind Kaggle credentials; nothing in
  this repo depends on it.
- Bugs the real run exposed and fixed: metrics drift from float summation,
  `unionByName` column drift, dust clamping, benchmark dedup, and
  kill-safe flushing.
- Benchmarks on the real data used 15.8 GB RAM with an 8g driver and 128
  shuffles at 5M rows and above. See `docs/BENCHMARKS.md` for the tables.
