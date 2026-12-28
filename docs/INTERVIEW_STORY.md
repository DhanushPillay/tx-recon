# INTERVIEW_STORY — the 90-second version

> Open with: "Payment webhooks arrive in real time, bank settlements arrive a
> day late and disagree about fees, and gateways can be consistently wrong. tx-recon matches gateway vs bank on three legs and proves every match is right."

## The script

1. **Grain.** One row per `transaction_id`, bucketed `bucket(16, transaction_id)` so the MERGE join keys are colocated on both sides. Webhooks stream in via Redpanda; settlements land as CSVs tagged to provider batches from `config/providers.yaml`. Grain + bucket + batch is the contract everything else hangs off.
2. **Fees.** MDR + 18% GST computed in integer paise — no floats, ever. Versioned rate cards (`effective_from/to`, per-merchant overrides). One canonical `FeeEngine`; the Spark SQL in the MERGE is generated from it (`build_fee_case_sql`), and a golden test pins SQL == Python across instruments, merchants, and edge amounts.
3. **Match.** A single idempotent Iceberg `MERGE` (4×UPDATE / 1×INSERT / no DELETE, see RUNBOOK): one shared clause preserves `MISSING_WEBHOOK` placeholders and `LATE_UNRESOLVED` placeholder rows, a null-amount guard catches unpriceable rows, a currency guard refuses cross-currency comparisons, then tolerance-aware (`|expected_net − settled| ≤ tolerance` ⇒ MATCHED) — re-runnable, late corrections converge because matched rows UPDATE. Batches land on a WAP branch (`ingest/YYYY-MM-DD`, `write.wap.enabled` + `spark.wap.branch` both required) and merge to `main` only on gate pass; per-provider `lag_days` drives `missing_within_lag`, and one global `LATE_SLA_DAYS` threshold drives late-SLA marking.
4. **Third leg.** Matches alone can be gateway-consistent yet wrong. `src/adapters/bank_statement.py` parses MT940 via `mt-940` into `bank_statements`; `build_bank_leg_sql` demotes MATCHED without independent bank credit to `EXCEPTION_MISSING_BANK_STATEMENT`.
5. **Prove it.** The 10k real sample joins through `FeeEngine.check_match`:
   94.6% match with orphans visible, gated at >= 85% — a drop means fee
   miscalibration or drift, not a bad seed.
   `make accuracy` runs it in ~10 seconds, no infra. Real thiru scale proves it at
   size: 12.6M rows end-to-end at 87.97% through the pipeline MERGE on a ~10% exception mix (89.98% is the loader-plan arithmetic — provenance below). The provenance of
   every number quoted here is in [docs/BENCHMARKS.md](BENCHMARKS.md); one figure that
   had no artifact behind it was removed rather than kept.

## Live demo (clean checkout, <5 min with docker)

```bash
docker compose up -d          # Redpanda + MinIO + Nessie
make accuracy                 # real-data gate: match_rate >= 85% on 10k sample + hardware fingerprint
python -m src.pipeline --date 2026-09-04               # real PG file (fail-closed, no synthesis)
```

## Questions you'll get

- *Why Iceberg MERGE over joins?* ACID upsert on the grain, so re-runs converge instead of duplicating; bucket(16) keeps the join keys colocated. The MERGE-shape test asserts **4×UPDATE / 1×INSERT / no DELETE** (MISSING+LATE shared preserve, null-guard, currency guard, fee check) and the maintenance order test pins `expire -> orphan 3d -> binpack -> manifests`.
- *Why integer paise?* Floats round; money must not. SQL uses integer `DIV` mirroring the engine exactly (`(a*b+5000)//10000` half-up).
- *Why both Pandera and quarantine?* WAP: contracts validate on the branch, failures isolate to `quarantine_*.csv` / DLQ and the branch is dropped — they never reach `main`. Add PAN Luhn gate + file `sha256` registry: same bytes twice is a redelivery, not double count.
- *Why a bank third leg?* Gateway pair can be consistently wrong. MT940 via `mt-940` provides independent credit evidence; without it `EXCEPTION_MISSING_BANK_STATEMENT` is invisible.
- *Why provider batches?* Calendar date creates false MISSINGs around cut-offs. Per-provider `lag_days` + the `missing_within_lag` gauge separates expected delay from truly missing. `late_sla_days` collapsed to one global `LATE_SLA_DAYS` threshold: the sweep reads the target table, so there is no provider to read per row.
- *How do you know a slowdown is real?* Baselines carry a hardware fingerprint; the regression gate warns on a new machine and fails on metric movement (>15% throughput drop, >20% p99 rise, >15% rows/sec drop, match_rate < 85%). `make regression` runs the full suite on both sides and gates throughput. CI's step compares the accuracy-only artifact, so there it gates match_rate alone and prints which metrics it compared. Every benchmark runs on real data (`results_real.json`).
- *What doesn't it do?* Single-node (13M proven, not billions), USD-magnitudes as notional INR, no transactional outbox — checkpoint + idempotent MERGE + bucket layout is the scale story. Full prod Terraform (KMS, per-table lifecycle, IAM) remains a skeleton. Webhook authenticity is unenforced in-repo by design: there is no HMAC helper and the Kafka source exposes no record headers, so verification can only live at the producer edge, outside this codebase. Wire auth is SASL via `REQUIRE_KAFKA_SASL`, which is off by default.

<!-- expansion-2026-docs -->
## Pitch flow

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
flowchart LR
  accTitle: Ninety-second pitch flow
  accDescr: Grain, fees, match, third leg, proof, in speaking order
    G["1 Grain<br/>bucket 16, provider batches"] --> F["2 Fees<br/>integer paise, one FeeEngine"]
    F --> M["3 Match<br/>one idempotent MERGE, WAP gate"]
    M --> T["4 Third leg<br/>MT940 bank evidence"]
    T --> P["5 Prove it<br/>94.6 percent sample, 87.97 percent pipeline"]
```

### Precision notes for follow-up questions

- On webhook authenticity: a signing library exists in the repo but is not
  wired into ingest, and the Kafka source exposes no record headers. Say so
  plainly and point to `SECURITY.md`: verification belongs at the producer
  edge, and the only wire control today is SASL behind
  `REQUIRE_KAFKA_SASL`, off by default.
- On the two percentages: 94.6% is the checked 10k sample mix; 87.97% is
  the full 12.6M pipeline run end-to-end. The 89.98% loader-plan figure is
  arithmetic over the same files, not a pipeline result. `docs/BENCHMARKS.md`
  has the provenance table if you are pressed.
- On scale honesty: 13M rows are proven on a single node. Billions would
  need the bucket layout plus partition evolution, not a new matcher.
- Close with the demo: accuracy gate first (seconds, no infra), then the
  fail-closed pipeline run on the real PG file.
