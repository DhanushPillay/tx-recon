# tx-recon benchmark paper: outline

Status: draft outline, 2026-12-10. Results placeholders are marked TBD.
Nothing in this outline is a measured accuracy claim. See Limitations.

## Title candidates

1. Fault sensitivity of exact-rule payment reconciliation under a seeded
   synthetic benchmark
2. A truth-before-mutation benchmark for three-leg payment reconciliation:
   exact rules, fuzzy matching, and scale
3. Measuring where exact reconciliation breaks: per-fault routing and
   matcher precision and recall on synthetic payment data

## Abstract skeleton (one paragraph, fill TBDs after Phases 3-4)

Payment reconciliation joins three records that should agree: a gateway
webhook, a settlement row, and bank evidence. Paired gateway and bank data
is not public, so reconciliation accuracy cannot be measured on independent
real-world data. We present a seeded synthetic benchmark in which ground
truth is written from the generator's own fee arithmetic before any fault
is applied, and each base transaction carries at most one fault from a
12-fault catalogue (F1-F12). We report (RQ1) per-fault routing recall for
exact-rule reconciliation, (RQ2) matcher precision and recall against
exact-only and fuzzy baselines, and (RQ3) wall time and candidate-pair
counts at 1M, 5M, and 12M rows with and without blocking. TBD: headline
RQ1 per-fault breakdown. TBD: RQ2 precision/recall change from matching,
and false promotions added. TBD: RQ3 latency and candidate counts at scale.
Results are reported as consistency with generator-written truth on
synthetic data, not as real-world accuracy.

## Honesty note that must survive into the paper

- There is no independently measured reconciliation accuracy in this
  repository, and there cannot be one from public data: no public file
  pairs gateway rows with bank settlement rows (`docs/BENCHMARKS.md`).
- The historical figure `match_rate = 94.63%` (8813 matched / 500
  mismatched / 492 orphans on a 9,805-row sample) is reproducible from the
  old loader's `sha256(seed|tx) % 100` bucket plan,
  `(196 + 8617) / (9805 - 492) = 0.94631`. It must never be presented as
  accuracy. It is a sample-mix check.
- Two denominators circulate for the 12.6M full-file run: pipeline MERGE
  end-to-end 87.97% with orphans in the denominator (joined 92.60%
  without); the `recon_accuracy.py` loader-plan harness reads 89.98% /
  94.71% on the same files because it dedups latest-wins where the
  pipeline fold sums duplicate settlements. The paper uses one
  denominator per table and says which.

## Research questions

### RQ1: Fault sensitivity of exact-rule reconciliation

Question: for each fault F1-F12, does the exact logic (exact transaction-id
join, fee tolerance, currency guard, bank evidence, lag/SLA ageing) route
the row to the expected status, and where does it fail?

Report, per fault: n, routing recall (correct expected status / n),
predicted status distribution, and the MATCHED-class confusion counts.
The scorer already emits per-fault buckets (`src/benchmark/scorer.py`,
`metrics()`).

| Fault | Mutation | Expected status in generator |
| :--- | :--- | :--- |
| F1 `id_typo` | one digit changed in webhook id | `EXCEPTION_MISSING_WEBHOOK` |
| F2 `id_truncation` | webhook id truncated by 2 chars | `EXCEPTION_MISSING_WEBHOOK` |
| F3 `missing_webhook` | webhook row absent, settlement inside lag window | `EXCEPTION_MISSING_WEBHOOK` |
| F4 `missing_bank` | no bank statement row | `EXCEPTION_MISSING_BANK_STATEMENT` |
| F5 `late_boundary` | no webhook; settlement age at, inside, or past lag/SLA bands | `EXCEPTION_MISSING_WEBHOOK` or `EXCEPTION_LATE_UNRESOLVED` |
| F6 `duplicate_redelivery` | webhook redelivered identically | `MATCHED` |
| F7 `split_instalment` | settled net split across two settlement rows | `MATCHED` (sum) |
| F8 `amount_noise` | settled delta within tolerance, or 50-5000 paise beyond | `MATCHED` or `EXCEPTION_FEE_MISMATCH` |
| F9 `rate_card_change` | `merch_001` credit card settled on v1 rates in the v2 period | `EXCEPTION_FEE_MISMATCH` |
| F10 `currency_mismatch` | settlement currency USD vs webhook INR | `EXCEPTION_CURRENCY_MISMATCH` |
| F11 `bank_no_link` | bank row present, `link_tx` empty | `MATCHED` via fuzzy bank arm |
| F12 `schema_drift` | settled amount written as rupees decimal | `PENDING_RECONCILIATION` (quarantined upstream) |

Profiles (generator `PROFILES`, fault probabilities):

| Profile | Use |
| :--- | :--- |
| `clean` | no faults; sanity check that clean rows stay `MATCHED` |
| `realistic` | default rates (total about 6.8%) |
| `stressed` | about 5x `realistic` on most faults |
| `adversarial` | about 10x `realistic` on most faults |

RQ1 result placeholder: TBD (Phase 4 Spark runs; Phase 1 offline numbers
are consistency checks only, see Limitations).

### RQ2: Matcher precision/recall vs baselines (Phase 3)

Question: can a downstream matcher recover rows that exact joining misses
(mainly F1/F2-style id damage) without promoting rows that should stay
exceptions?

Baselines, in order:

| ID | System | Notes |
| :--- | :--- | :--- |
| B0 | Exact-only | exact id join + fee tolerance + currency guard + linked bank evidence |
| B1 | Exact + bank-fuzzy | B0 plus the existing unlinked-bank arm (equal amount, merchant, instrument) |
| B2 | Rule-score matcher v1 | untrained hand-set weights over candidate features, thresholded; the planned rule-score v1 |
| B3 | Logistic matcher | logistic regression on the same features, trained on train seeds only |

Report per baseline: MATCHED-class precision, recall, F1, false promotions
count, false promotion rate over truth-not-MATCHED, and review rate
(fraction predicted not MATCHED). Definitions already exist in
`scorer.metrics()`.

Kill-gate: the matcher work has a pre-registered kill-gate. The numeric
threshold is fixed on the dev seed (seed 4, see Methods) before any test
seed is scored, and the gate is stated in the paper before results. If B2
or B3 does not clear the gate on dev (improve recall at no worse false
promotion budget), the matcher is reported as a negative result and is not
tuned further on test seeds. Numeric gate value: TBD (pre-register on dev).

Matcher feature note: string similarity uses normalised Levenshtein
distance, a deviation from Jaro-Winkler. Reason: Spark SQL provides a
built-in `levenshtein` function, so scoring stays SQL-only with no UDF;
Jaro-Winkler would need a custom function in the SQL path. Normalised
distance is `1 - levenshtein(a, b) / max(len(a), len(b))`. This matcher is
planned Phase 2/3 work; it is not in the tree at outline date.

RQ2 result placeholder: TBD (Phase 3).

### RQ3: Latency and candidate-count scaling (Phase 4)

Question: how do wall time and scored candidate pairs grow at 1M, 5M, and
12M base transactions, before and after blocking?

Report per scale: base rows in each leg, candidate pairs before blocking,
candidate pairs after blocking, matcher scoring time, end-to-end time,
hardware fingerprint. Blocking keys are part of the method (TBD: final
blocking spec in Phase 2/3).

Existing context, not a substitute: `docs/BENCHMARKS.md` holds Iceberg
MERGE wall times at 1M/5M/12M for a different harness (derived real-data
loader, exact MERGE only). RQ3 numbers must come from the Phase 4
benchmark runs, not from that table.

RQ3 result placeholder: TBD (Phase 4).

## Contributions

1. A seeded fault-injection generator (12 faults, 4 profiles) that writes
   truth from its own fee arithmetic before mutation, and never calls the
   pipeline code under test.
2. A per-fault routing breakdown for exact-rule reconciliation, so a
   single match rate cannot hide which fault classes route correctly.
3. A baseline ladder for matching (exact-only, exact+bank-fuzzy, rule
   score, logistic) scored under one held-out seed discipline, with a
   pre-registered kill-gate for the matcher.
4. A scale report (1M/5M/12M) giving candidate-pair counts before and
   after blocking next to wall time, for the SQL scoring path.
5. A reproducibility pack (Zenodo) with generator, a clean synthetic
   sample, and truth only. No row-level third-party data.

## Methods

### System under test

The pipeline has three legs converging on one Iceberg table
(`docs/ARCHITECTURE.md`): streaming webhook ingestion, daily batch
reconciliation by `MERGE INTO ... ON transaction_id` on a WAP branch, and
bank evidence from MT940 statements. Only two legs may insert; the bank
leg and the residual scorer only demote. Nothing promotes a row back to
MATCHED. Batch publish is gated: Write-Audit-Publish with a PAN gate, a
file registry, quarantine, then WAP branch merge to main only on gate
pass, with SLO checks. RQ1 scores the exact logic; RQ2 adds a matcher
stage downstream of exact logic; RQ3 runs the real pipeline.

### Clean synthetic base

The benchmark base is generated clean and synthetic in
`src/benchmark/generator.py`: transaction ids `tx_0000001...`, eight
merchant ids, six instruments with fixed weights, gross amounts drawn
uniformly from 100 to 500,000 paise, providers with fixed weights.
It is never derived from the `thiru1711/Financial_Transactions` dataset,
and no thiru-derived rows are redistributed. (The older real-data loader
in `src/adapters/real_data.py` is a separate harness and is out of scope
for the benchmark claims.)

### Truth-before-mutation independence

The generator computes truth at generation time from its own fee
arithmetic. Rate tables are deliberately duplicated in generator.py, not
imported from pipeline config, so benchmark truth stays independent of
the code under test; the manifest records the generator version. Truth
rows carry the true id, observed ids, fee/gst/net, fault type and detail,
and expected final status. The scorer predicts statuses from observed
rows only and never reads truth (`scripts/run_benchmark.py` writes truth
before mutation; the scorer never writes ground truth).

### Seeded profiles

Generation is seeded (`BenchmarkConfig.seed`, `random.Random(seed)`), so a
dataset is reproducible from `(seed, profile, n, period, batch_date,
tolerance)`. `scripts/run_benchmark.py` writes `webhooks.csv`,
`settlements.csv`, `bank_rows.csv`, `truth.csv`, `manifest.json`, and
`metrics.json` per run. The manifest records fault probabilities and
counts by fault and by expected status.

### Hand-audit protocol (200 rows)

Each run writes `audit_sample.csv`: a deterministic sample of 200 truth
rows (`sample_audit_rows`, seed 42) with blank `auditor_verdict` and
`auditor_notes` columns. Protocol: an auditor who did not write the
expected status reads the observed rows only, records a verdict per row,
and disagreements between auditor verdict and generator truth are
reported in the paper. TBD: completed audit counts and disagreement rate.

### Held-out seeds discipline

Planned split for matcher work (Phase 3):

| Split | Seeds | Use |
| :--- | :--- | :--- |
| Train | 1, 2, 3 | fit logistic matcher (B3) |
| Dev (calibration) | 4 | thresholds, kill-gate value |
| Test | 5, 6, 7 | reported once, never tuned on |

Test also includes unseen merchants. Note: the current generator draws
merchants from a fixed 8-merchant tuple, so unseen-merchant test data
needs a generator config change before Phase 3. Until then, do not claim
unseen-merchant results. Rule: never tune on test.

### Scoring path

Phase 1 scoring is an offline exact-reference evaluator
(`src/benchmark/scorer.py`) that mirrors the pipeline's exact-logic
routing in plain Python so metrics run without Spark/Iceberg services.
Production scoring is SQL: the fee/tolerance CASE, the residual scorer
(`score_match_sql`), and the bank leg all run as Spark 3.5.1 SQL, with the
pure-Python scorer kept as an auditable oracle. Phase 4 replaces the
offline evaluator with the real pipeline at scale (RQ3); until then the
offline evaluator stands in for the Spark pipeline.

## Limitations (mandatory, honest)

1. Synthetic-only ground truth. There is no independent real-world
   accuracy measurement, and none is claimed. Paired gateway and bank
   data does not exist in public.
2. Phase 1 offline scorer shares generator semantics. The offline exact
   evaluator mirrors the same fee arithmetic and routing rules the
   generator used to write truth. Perfect precision/recall there
   (P/R = 1.0, if observed) is consistency between generator and scorer,
   not accuracy against the world. Any Phase 1 table must say this.
3. Single currency, limited gateways. The generator is INR-only
   (F10 is a deliberate mismatch fault, not multi-currency support) and
   models four providers with fixed lag/SLA windows. Results do not
   transfer to multi-currency or other-gateway settings without new runs.
4. Rule-score matcher v1 is untrained until Phase 3. Hand-set weights and
   a dev-set threshold are a baseline, not a learned matcher. Logistic
   results exist only after Phase 3 training on train seeds.
5. One fault per transaction. Each base transaction carries at most one
   fault by construction. Interactions between faults (for example id
   damage plus missing bank evidence) are out of scope.
6. Fixed fee and merchant universe. Eight merchants, six instruments,
   two rate-card versions, one merchant override pair on v2. Unseen
   merchants are planned test data, not current data.
7. Scale numbers are hardware-bound. RQ3 wall times describe the stated
   single-node host and Spark configuration only.

## Reproducibility and Zenodo pack

Planned pack contents (description only; upload is a later step):

- `src/benchmark/generator.py` and `src/benchmark/scorer.py` at the
  tagged commit, plus `scripts/run_benchmark.py`
- One clean synthetic sample dataset (webhooks, settlements, bank rows)
  generated from a stated seed and profile
- The matching `truth.csv` and `manifest.json` for that sample
- The blank 200-row audit sample template
- `docs/BENCHMARKS.md` honesty notes and this outline

Excluded by design: any thiru1711-derived row data (unlicensed upstream;
see `docs/ZENODO.md` and `SECURITY.md`), `results/` run directories, and
credentials. The pack must let a reader regenerate every reported table
from seed + profile + commit.

## Open placeholders checklist

- [ ] RQ1 per-fault table from Phase 4 Spark runs (offline Phase 1 numbers
      labelled as consistency only)
- [ ] Kill-gate numeric threshold, pre-registered on dev seed 4
- [ ] RQ2 baseline table (B0-B3) with false promotions and review rate
- [ ] RQ3 scale table: candidates before/after blocking at 1M/5M/12M
- [ ] Hand-audit completion: 200 rows, disagreement rate
- [ ] Unseen-merchant generator config for test seeds 5-7
- [ ] Zenodo DOI for the reproducibility pack

<!-- expansion-2026-docs -->
## Research flow

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
  accTitle: Paper research flow
  accDescr: Fault sensitivity first, matcher baselines second, scaling third
flowchart TB
    BASE["Clean synthetic base<br/>truth before mutation"] --> RQ1["RQ1 Fault sensitivity<br/>F1-F12, four profiles"]
    RQ1 --> RQ2["RQ2 Matcher baselines<br/>B0 exact to B3 logistic"]
    RQ2 --> KILL{"Kill gate on<br/>dev seed 4?"}
    KILL -->|pass| RQ3["RQ3 Latency scaling<br/>1M, 5M, 12M candidates"]
    KILL -->|fail| STOP["Stop and revise<br/>pre-registered rule"]
    RQ3 --> PACK["Zenodo pack<br/>generator, scorer, sample"]
```

### How the phases depend on each other

- RQ1 can start from the existing generator: faults F1-F12 across clean,
  realistic, stressed, and adversarial profiles, with truth recorded
  before mutation so labels never depend on the matcher under test.
- RQ2 is gated. Baselines B0 (exact) through B3 (logistic) run only after
  the pre-registered kill gate on dev seed 4; a fail stops the line rather
  than inviting post-hoc tuning.
- RQ3 measures latency and candidate counts at 1M/5M/12M. It reuses the
  MERGE timings already proven locally but reports them under the paper's
  own protocol, not by copying README numbers.
- Held-out discipline is fixed: train seeds 1-3, dev 4, test 5-7, plus an
  unseen-merchant gap. The 200-row hand audit (seed 42) anchors label
  quality independently of all of it.
