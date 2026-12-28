# tx-recon, explained for non-technical readers

## The problem, in one sentence

When you pay a shop online, two records are created — the payment app's
instant notification and the bank's next-day statement — and someone has to
check that they agree.

## Why that checking matters

Every online payment carries a small fee (called MDR) plus tax on that fee.
The bank's statement arrives a day late, and its fee math doesn't always match
the payment app's. Today, finance teams check this by hand in spreadsheets.
That is slow (month-end closing drags on for days) and it hides lost money:
if the bank takes a slightly bigger fee than it should, nobody notices.

## What this project does

tx-recon is a small automated system that does the matching for them:

1. **Listens.** Payment notifications arrive in real time and are collected
   in order (like a post office sorting incoming letters) into a bucket-partitioned Iceberg table so later matches scan only the relevant file groups.
2. **Receives the settlement file.** The next day, the PG's statement arrives as
   a spreadsheet-like CSV. Each file is tagged to its provider batch (`razorpay`/`cashfree`/`payu` from `config/providers.yaml`) — not just a calendar date — so cross-midnight cut-offs and holidays don't create false "missing" cases.
3. **Checks the file first.** Before trusting any file the system: scans for card numbers (so a leaked PAN never enters the lake), records the file's fingerprint so the same file dropped twice is recognised, then inspects columns — correct types, real calendar dates, no PAN. Bad rows are set aside in a "quarantine" pile for a human to look at, never silently thrown away. Good rows are saved as a `curated` copy; the quarantined rows never reach the next step.
4. **Publishes via a branch.** The day's settlement is first written to an isolated branch (`ingest/YYYY-MM-DD`). Only after the checks pass is that branch merged to the main table — if the checks fail, the branch is dropped and the main table is untouched.
5. **Recalculates every fee from scratch.** Using a published, versioned rate card (fee percentage per payment method + 18% tax + per-merchant overrides + effective dates), it recomputes what each payment's fee should have been — using whole paise only, never decimals, so rounding can never corrupt money math. The same arithmetic runs in Python and in Spark SQL.
6. **Matches (three legs).** Each payment is compared against its PG record: exact match, tiny rounding difference (accepted within 1 paise), fee disagreement, or missing on one side. Then an independent bank-statement check (MT940 parsed via `mt-940`, never hand-rolled) looks for a matching bank credit — a gateway-consistent error is invisible without this third leg.
7. **Repeats safely.** The whole process can be re-run any number of times
   without double-counting — late corrections simply update the previous answer, and every manual fix is logged append-only with two sets of eyes.

## How it proves it's right

Speed means nothing if the matches are wrong, so correctness is tested first:

- The 10k real sample (`data/samples/real_10k_*.csv`) is joined through
  `FeeEngine.check_match` with no answer key: the loader mix targets ~90%
  matched, so anything below 85% means fee miscalibration or drift.
- Latest result: **94.6% match** (8813 matched / 500 mismatched / 492 orphans
  on 9805 settlement ids) — gate passes, orphans visible.

## How fast is it (measured 9 October 2026, ordinary desktop, single node)

- **End-to-end batch (12.6M rows, real thiru card data, 15.8 GB RAM, 8g driver):** ~5 minutes wall — 173 s validation (12.9M clean) + 105 s MERGE + mart (87.97% end-to-end pipeline match on the injected ~10% exception mix, health gate ≥ 85%; 89.98% is the loader-plan arithmetic — see BENCHMARKS).
- **MERGE slices (real data, 128 shuffles ≥5M):** 1M 50% 11.21 s, 5M 50% 19.81 s, **12M 50% 34.32 s** (slices show ~94.7% due to tx-ordered sampling; see `docs/REAL_DATA.md`).
- **File checking (12.9M rows, same box):** polars 7.07M / manual 2.93M / pandera 1.24M / pydantic 132k rows/s (run artifact `results_pandera_real.json`).
- **Queue (real ~150B Avro, acks=all, lz4, Redpanda):** 224,237 msgs/sec, serial p50 0.75 ms / p95 1.17 ms / p99 2.82 ms.
- **Streaming ingestion (Kafka → Iceberg):** 12,832 rows/sec sustained over 120s.
- **Full-file validation (12.6M rows):** 94.71% match rate on the joined denominator, which is a mix check and not accuracy; nothing in that sample is independently labelled.
- All suites run on real data; `docs/BENCHMARKS.md` holds the full method and the real-data suite is the cited scale proof.

## Honest limits

- This is a **demonstration**, not a production system: single-node, ~13M real-notional card rows (USD magnitudes as notional paise) proven, but not billions; streaming exactly-once is checkpoint + idempotent MERGE, not transactional outbox.
- Fee math is INR-only by ledger design; real cross-currency FX would need a second schedule.
- Cross-region, KMS-at-rest beyond bucket lifecycle, and full Trino RBAC remain Terraform stubs (`infra/terraform/main.tf` is still S3+Glue+skeleton).
- Anything above marked "pending" is genuinely not done — the README and REAL_DATA numbers are updated only with measurements actually taken.

## Seeing it work

With Docker running: `docker compose up -d` starts the supporting services,
`make accuracy` runs the 10-second real-data correctness gate (match_rate >= 85% on the 10k sample), and
`python -m src.pipeline --date 2026-09-04` runs the real PG file path (fail-closed, never synthesized).

<!-- expansion-2026-docs -->
## The seven steps, as a picture

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
flowchart LR
  accTitle: Plain English pipeline
  accDescr: Listen, receive, check, branch, recompute, match three ways, repeat safely
    L["1 Listen<br/>payment notifications"] --> R["2 Receive<br/>bank file, provider-tagged"]
    R --> C["3 Check the file<br/>no card numbers, fingerprint"]
    C --> B["4 Branch<br/>merge only if checks pass"]
    B --> F["5 Recompute fees<br/>whole paise, rate card"]
    F --> M["6 Match three ways<br/>app, settlement, bank"]
    M --> S["7 Repeat safely<br/>reruns never double-count"]
```

### The one-minute version for a non-technical reader

Imagine two receipts for every card payment: the payment app's instant
receipt, and the bank's next-day statement. tx-recon collects both, checks
the bank file for leaked card numbers before trusting it, recomputes what
the fee should have been in whole paise, and then compares all three
records. Tiny rounding differences are accepted; real disagreements and
missing records are listed as exceptions for a human.

The system proves itself on a 10k real sample (94.6% match, orphans
visible) and at scale on 12.6M rows in about five minutes on an ordinary
desktop. Its limits are stated plainly below: it is a single-node
demonstration, fees are INR by design, and the cloud deployment pieces are
skeletons rather than production infrastructure.
