# Data Dictionary

Schema reference for the core data structures in tx-recon. Every column, type, and constraint that flows through the pipeline.

## Webhook table (`nessie.db.webhooks`)

Ingested from Kafka by `src/ingestion/ingest_webhooks.py`. The Avro wire format carries 7 fields (the last, `currency`, optional); the Iceberg table adds 4 enrichment columns and 2 duplicate-audit columns, for 13 total, and is `PARTITIONED BY bucket(16, transaction_id)` so MERGE join keys are colocated.

| Column | Type | Source | Nullable | Description |
| :--- | :--- | :--- | :--- | :--- |
| `transaction_id` | `string` | Avro | no | Primary key. Format `tx_[a-f0-9]{12}`. Bucket key. |
| `amount_paise` | `bigint` | Avro | yes | Transaction amount in paise (1 INR = 100 paise). |
| `gateway_status` | `string` | Avro | yes | Gateway-reported status: `SUCCESS`, `FAILED`, etc. |
| `timestamp_utc` | `string` | Avro | yes | ISO 8601 timestamp of the webhook event (watermarked for dedup state). |
| `merchant_id` | `string` | Avro | yes | Merchant identifier (e.g. `merch_12345`). |
| `processing_run_id` | `string` | Avro | yes | Batch run identifier, if applicable. |
| `reconciliation_status` | `string` | Enriched | yes | Set to `gateway_status` at ingest. Later overwritten by MERGE to one of the terminal statuses (see below). |
| `bank_ref_id` | `string` | Enriched | yes | Bank reference ID from the settlement file. `NULL` until reconciliation populates it. |
| `ingested_at` | `timestamp` | Enriched | yes | Spark `current_timestamp()` at ingest time. |
| `instrument_type` | `string` | Enriched | yes | PG instrument, populated by batch MERGE (canonical `INSTRUMENT_TYPES` + `UNKNOWN` quarantine path). |
| `duplicate_mutation_count` | `bigint` | Enriched | yes | Number of later webhook deliveries for an already-terminal transaction whose amount disagreed. The settled amount is never overwritten; only this counter and `last_duplicate_at` change. |
| `last_duplicate_at` | `timestamp` | Enriched | yes | When the most recent disagreeing duplicate arrived. `NULL` until the first one. |
| `currency` | `string` | Avro | yes | ISO 4217 code declared by the gateway. `NULL` when the gateway did not declare one; deliberately not defaulted to INR. |

### DLQ table (`nessie.db.webhooks_dlq`)

Malformed or invalid webhooks (corrupt Avro decode, a non-positive amount that is not a recognised reversal status, or `transaction_id IS NULL`). 7 columns, no enrichment fields; `payload_hash` is a derived content key.

| Column | Type | Nullable |
| :--- | :--- | :--- |
| `transaction_id` | `string` | yes |
| `amount_paise` | `bigint` | yes |
| `gateway_status` | `string` | yes |
| `timestamp_utc` | `string` | yes |
| `merchant_id` | `string` | yes |
| `processing_run_id` | `string` | yes |
| `payload_hash` | `string` | yes |

`payload_hash` is a SHA-256 over the six payload columns, with `NULL` coalesced to the empty string. It is the MERGE key, so replaying the same poison row lands once even when `transaction_id` is `NULL`.

## Settlement CSV (`data/settlement_YYYYMMDD.csv`)

**Derived here, not downloaded.** The gateway leg is the public `thiru1711` dataset, but no public source pairs gateway rows with settlement rows, so the nets come from an independent loader-side schedule (`src/adapters/real_data.py`, `build_real_files`, calibrated to `fee_rates.yaml` v1 — see `docs/REAL_DATA.md`). Full files land under `data/`, the 10k sample is checked in at `data/samples/`. Validated by Pandera (`src/validation/settlement_schema.py`) before reaching Spark. Every row is scanned for PAN (`src/validation/pan_guard.py`, issuer-prefixed Luhn) and the file's `sha256` is recorded in `data/.processed_files.json` (`src/validation/file_registry.py`) only once the batch validates and curates cleanly — same bytes under a different name warn as redelivery, and a quarantined batch records nothing.

### Minimal 5-column format (Generic adapter)

| Column | Type | Nullable | Unique | Constraint | Description |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `bank_ref_id` | `string` | no | yes | | Bank reference / UTR. |
| `transaction_id` | `string` | no | yes | `^tx_[a-f0-9]{12}$` | Matches a webhook `transaction_id`. |
| `settled_amount_paise` | `int` | no | | `> 0` | Net amount deposited. |
| `settlement_date` | `string` | no | | `^\d{4}-\d{2}-\d{2}$` + valid calendar | ISO date of settlement. |
| `instrument_type` | `string` | no | | `IN` (see below) | Payment method used. |

### Canonical 13-column format (adapters)

`src/adapters/settlement.py` normalizes Razorpay, Cashfree, and PayU CSVs into this shape (12 + `provider`). The extra 8 columns are nullable `Int64` or `string` and carry PG-specific detail. `provider` is stamped by the adapter from `detect_adapter` / header heuristics and survives `curated_*` → MERGE.

| Column | Type | Description |
| :--- | :--- | :--- |
| `transaction_id` | `string` | PG payment ID mapped to canonical format. |
| `bank_ref_id` | `string` | UTR or settlement reference. |
| `settled_amount_paise` | `Int64` | Net settlement in paise (INR decimal converted via `Decimal`). |
| `settlement_date` | `string` | ISO date. |
| `instrument_type` | `string` | Canonical instrument (see below). Unknown strings normalize to `UNKNOWN` and quarantine, never silently priced as `CREDIT_CARD`. |
| `merchant_id` | `string` | `UNKNOWN` if PG file is single-account. |
| `fee_paise` | `Int64` | PG-reported fee in paise. |
| `gst_paise` | `Int64` | PG-reported tax in paise. |
| `settlement_id` | `string` | PG settlement batch ID (e.g. `setl_...`). |
| `utr` | `string` | Bank UTR, often same as `bank_ref_id`. |
| `currency` | `string` | ISO 4217 code, validated `isin(["INR"])` (NULL → INR at normalization, non-INR → quarantine). |
| `gross_amount_paise` | `Int64` | Pre-fee gross amount in paise. |
| `provider` | `string` | PG identity (`razorpay`/`cashfree`/`payu`/`gateway` fallback) — drives `config/providers.yaml` lag/SLA windows. |

### Bank statement (third leg)

`src/adapters/bank_statement.py` parses MT940 via `mt-940` into a Spark-visible frame (also validated for WAP publish):

| Column | Type | Description |
| :--- | :--- | :--- |
| `bank_ref` | `string` | `customer_reference` / `bank_reference`. |
| `amount_paise` | `int` | Signed paise, `Decimal` HALF_UP → int. The sign comes from `mt940`, which negates on a `D` mark; the parser is called with `reversal_sign` and `case_insensitive_marks` on so `RC` and lowercase `d` are signed too. |
| `value_date` | `string` | `YYYY-MM-DD` from MT940 `:61:` value date. |
| `direction` | `string` | `CREDIT` / `DEBIT`, read off the sign of `amount_paise` so the label cannot contradict the amount. |
| `link_tx` | `string` | `TXN\d{6,}` from narration, or `NULL`. |
| `narration` | `string` | `transaction_details` + `extra_details` (≤256c). |

 Evidence for a settlement is an exact `link_tx = transaction_id` OR (`link_tx IS NULL` AND `ABS(bank.amount - settled) ≤ 1` AND `ABS(DATEDIFF(bank.value_date, settlement_date)) ≤ lag_days`). The amount-and-date arm is open only to a statement that names no transaction, because a linked line is evidence about the transaction it names. Both directions read the same relation: a statement already linked elsewhere, and matched by nothing, is counted as an orphan. See `src/processing/reconcile.py: build_bank_leg_sql` and `_bank_orphan_where`.

## Reconciliation statuses

Written to `reconciliation_status` by the MERGE in `src/processing/reconcile.py`, by the bank leg, and by ingestion. Only `MATCHED` and `EXCEPTION_MISSING_BANK_STATEMENT` are terminal (`src/common/schemas.py: TERMINAL_STATUSES`); the rest can be refreshed by a later run, which is how a corrected settlement promotes a mismatch back to `MATCHED` without an operator.

| Status | Meaning | Set by |
| :--- | :--- | :--- |
| `MATCHED` | Webhook amount minus fee (MDR + GST) equals settled amount within tolerance, *and* bank evidence exists when the third leg is run. | MERGE `WHEN MATCHED` with fee check. |
| `EXCEPTION_FEE_MISMATCH` | Fee check failed: difference exceeds tolerance. Also set when the webhook amount is NULL and the fee cannot be computed at all. | MERGE `WHEN MATCHED` with `> tolerance` (3rd `WHEN MATCHED`), and the 2nd clause for NULL `amount_paise`. |
| `EXCEPTION_MISSING_WEBHOOK` | Settlement received but no matching webhook exists. Placeholder row inserted with `amount_paise = settled_amount` and `gateway_status='UNKNOWN'`. | MERGE `WHEN NOT MATCHED`. |
| `EXCEPTION_MISSING_BANK_STATEMENT` | Gateway pair matched but no independent bank credit found (third leg). Gateway-consistent errors are invisible without this. | Bank leg `MERGE WHEN MATCHED AND status=MATCHED -> UPDATE` (`src/processing/reconcile.py: build_bank_leg_sql`). |
| `EXCEPTION_DUPLICATE_SETTLEMENT` | Multiple settlement rows for the same `transaction_id` in one file. | Defined in `schemas.py`; *not* quarantined (`unique=False`) — byte-identical redeliveries collapse pre-MERGE by `WINDOW row_number()` over the full row, then `fold_settlements` sums the remaining rows per transaction (split instalments add up to the settled amount; a regenerated duplicate with a fresh `bank_ref_id` therefore doubles the settled amount and lands in fee mismatch). Counted as `duplicate_settlement_rows`. |
| `EXCEPTION_DUPLICATE_WEBHOOK` | Multiple webhooks for the same `transaction_id`. | Defined in `schemas.py`; streaming `dropDuplicates` + watermark prevents this at ingest. |
| `EXCEPTION_INVALID` | Failed schema validation or quarantine (`quarantine_*.csv` / DLQ). | Defined in `schemas.py`; Pandera quarantine + DLQ path. |
| `EXCEPTION_LATE_UNRESOLVED` | `MISSING_WEBHOOK` or `PENDING_RECONCILIATION` older than the `LATE_SLA_DAYS` window (default 7), measured back from the batch date. Terminal for the batch MERGE, which preserves it (status untouched; only `bank_ref_id` and `instrument_type` refresh) so re-runs stay idempotent; only a late-arriving webhook heals it via ingestion MERGE. | Late-SLA sweep in `reconcile.py` (single-table `UPDATE` over the target, so it ages rows from earlier batches too); preserved by the batch MERGE's 1st `WHEN MATCHED` clause, which is shared with `EXCEPTION_MISSING_WEBHOOK`. |
| `EXCEPTION_CURRENCY_MISMATCH` | Both sides exist but name different currencies, so the two paise amounts are not the same unit and no fee comparison is meaningful. | Batch MERGE decision tree, before the tolerance arm (`currency_mismatch_guard` in `reconcile.py`); counted as `batch_EXCEPTION_CURRENCY_MISMATCH`. |
| `EXCEPTION_REVERSAL` | A webhook with a non-positive amount and a gateway status in `REVERSAL_GATEWAY_STATUSES`: a refund or a reversal. The settlement contract carries no direction field yet, so the row is parked here rather than matched or thrown away. | Ingestion status assignment (`src/ingestion/ingest_webhooks.py`); counted as `EXCEPTION_REVERSAL` in the next batch's counts. |
| `PENDING_RECONCILIATION` | A webhook ingested and waiting for its settlement. Not a placeholder: a fresh row still reaches the tolerance arm. | Ingestion, on insert and on a late-arriving webhook's heal; the batch MERGE refreshes these rows rather than overwriting their status. |

## Reversal and refund vocabulary

Single source of truth: `src/common/schemas.py:REVERSAL_GATEWAY_STATUSES`. Gateways disagree on the spelling, so this is the vocabulary this repo reads as money moving backwards, not a provider's specification. Compared case-insensitively after trimming.

| Value | |
| :--- | :--- |
| `REFUND` | Provider-reported refund. |
| `REFUNDED` | Refund already completed at the gateway. |
| `REFUND_PENDING` | Refund requested, not yet settled. |
| `PARTIAL_REFUND` | Some of the original amount came back. |
| `REVERSED` | The authorisation was pulled. |
| `REVERSAL` | The transfer was pulled. |
| `CHARGEBACK` | The issuer took the money back. |
| `DISPUTE` | The holder opened a dispute. |

The predicate in `src/ingestion/ingest_webhooks.py` needs both conditions: a non-positive `amount_paise` **and** one of these statuses. A webhook with a non-positive amount and a forward status satisfies neither the reversal nor the forward predicate, so it reaches the table as neither. Extend this list when you integrate the provider whose spelling is missing.

## Instrument types

Single source of truth: `src/common/schemas.py:INSTRUMENT_TYPES`. Keys in `config/fee_rates.yaml`. The MERGE generates a `CASE WHEN` per instrument.

| Value | Description |
| :--- | :--- |
| `UPI` | Unified Payments Interface (zero MDR by NPC mandate). |
| `CREDIT_CARD` | Credit card payments. |
| `DEBIT_CARD` | Debit card payments. |
| `NETBANKING` | Internet banking transfers. |
| `WALLET` | Prepaid wallets (PhonePe, Paytm, etc.). |
| `INTERNATIONAL` | Cross-border payments. |

## Fee calculation

All math is integer-only in paise. No floating-point money.

```
fee_before_gst = (amount_paise * mdr_rate_bps + 5000) // 10000
gst_paise      = (fee_before_gst * (gst_on_mdr * 100) + 5000) // 10000
total_fee      = fee_before_gst + gst_paise
net_paise      = amount_paise - total_fee
```

The `//` operator is floor division. The `+ 5000` before `// 10000` implements half-up rounding to the nearest paisa. The same formula appears in Spark SQL via `DIV 10000` in `reconcile.py`.

Worked example: a Rs.1,000 (100,000 paise) credit card payment at 200 bps MDR + 18% GST:

```
fee_before_gst = (100000 * 200 + 5000) // 10000 = 2000   (Rs.20)
gst_paise      = (2000 * 1800 + 5000) // 10000   = 360    (Rs.3.60)
net_paise      = 100000 - 2360                     = 97640  (Rs.976.40)
```

## Versioned rate cards

`config/fee_rates.yaml` supports a `history` list of rate cards with `effective_from` / `effective_to` date ranges. The MERGE uses a versioned `CASE` on `settlement_date` so historical settlements use the rates that were active when they settled.

```
CASE
  WHEN s.settlement_date >= '2025-04-01' THEN <v2 fee CASE>
  ELSE <v1 fee CASE>
END
```

Per-merchant negotiated rates override instrument rates within each card. The MERGE checks `merchant_id` before `instrument_type`.

## Batch metrics file

`data/metrics_YYYYMMDD.json` records what one batch run did, and is checked in as the run's own account of itself. `batch_date` is the date it read; the rest sits under `counts`.

| Key | Meaning |
| :--- | :--- |
| `settlement_rows_total` | Settlement rows that passed validation, before the duplicate collapse. |
| `settlement_rows_deduped` | Rows after that collapse: one row per transaction, with split instalments summed into the single payout they add up to. |
| `settlement_rows_evaluated` | Deduped rows with a non-null `settled_amount_paise`. The match rate is computed over this. |
| `duplicate_settlement_rows` | `total` minus `deduped`, and the same number under `batch_EXCEPTION_DUPLICATE_SETTLEMENT`. |
| `MATCHED`, `EXCEPTION_*` | Row counts per status after the MERGE and the bank leg. |
| `batch_*` | The same counts in the shape the SLO gate and the drift check read, plus `batch_match_rate` = `MATCHED / settlement_rows_evaluated`. |
| `late_unresolved_marked` | Rows this run aged to `EXCEPTION_LATE_UNRESOLVED` for being past the global late SLA (`LATE_SLA_DAYS`, default 7) measured from the batch date. Per-provider `lag_days` drives `missing_within_lag` instead. |
| `missing_within_lag` | Rows in `EXCEPTION_MISSING_WEBHOOK` whose settlement date is still inside that window, so the webhook can still arrive. |
| `dlq_depth`, `late_unresolved_total` | Table-wide counts, reported as 0 when the table does not exist yet. |
| `residual` | Rows left after the residual pass. |
| `bank_statement` | Bank-leg counter, 0 when no statement file was supplied. |

One rule ties the file together: every `batch_`-prefixed integer has to sum to `settlement_rows_evaluated`, which is what `check_batch_drift` in `src/pipeline.py` enforces. A run that adds a status without adding its mirror fails that check instead of quietly publishing a rate over part of its own rows.

`data/metrics_20260904.json` is the shipped example: 10,000 settlement rows, 9,805 after the collapse, 8,813 matched, `batch_match_rate` 0.8988.

<!-- expansion-2026-docs -->
## Table relationships

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
flowchart LR
  accTitle: Core tables and files
  accDescr: Webhooks, settlements, and bank statements join on transaction and bank references
    WH["webhooks<br/>13 columns, bucket 16"] --> DLQ["webhooks_dlq<br/>7 columns, payload_hash"]
    ST["Settlements<br/>5-col minimal, 13-col canonical"] -->|transaction_id| WH
    BK["Bank statements<br/>MT940 third leg"] -->|link_tx or amount window| WH
    WH --> MET["Batch metrics<br/>drift sum rule"]
    MET --> EX["Example metrics_20260904<br/>8813 of 9805 = 0.8988"]
```

### Join keys that matter

- `transaction_id` is the grain everywhere. Webhooks are bucketed by it;
  settlements and bank rows join back to it.
- The bank evidence rule accepts an exact `link_tx` match, or an unlinked
  credit within 1 paise and the configured lag window.
- Statuses are set in exactly one place each: the dictionary table above is
  the authority for which MERGE arm or pass writes which status.
- Reversal vocabulary (`REFUND` and friends) is matched as text from the
  bank narrative; instruments are the fixed set `UPI`, `CREDIT_CARD`,
  `DEBIT_CARD`, `NETBANKING`, `WALLET`, and `INTERNATIONAL`.
- Fee math is `(amount * bps + 5000) // 10000` in integer paise against
  versioned rate cards; the metrics file closes the loop per batch.
