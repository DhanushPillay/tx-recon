"""Fault-injection benchmark generator for tx-recon v2.

Ground truth is computed HERE, at generation time, from this module's own
fee arithmetic — never by calling pipeline code. The rate tables mirror
config/fee_rates.yaml values deliberately duplicated (not imported) so the
benchmark's truth stays independent of the code under test; if the config
rates change, update the tables below and the manifest records the version.

Every base transaction carries at most ONE fault. Expected statuses follow
pipeline semantics with the bank leg wired:
  - exact join on transaction_id; fee tolerance default 1 paise
  - missing webhook aged past late_sla_days -> EXCEPTION_LATE_UNRESOLVED
  - missing bank evidence -> EXCEPTION_MISSING_BANK_STATEMENT
  - schema-drifted settlement is quarantined upstream, so its webhook
    stays PENDING_RECONCILIATION
"""

from __future__ import annotations

import csv
import json
import os
import random
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date, timedelta

GENERATOR_VERSION = "tx-recon-v2-phase1-1"

# (mdr_bps, gst_bps) per instrument — mirrors config/fee_rates.yaml.
INSTRUMENT_RATES: dict[str, tuple[int, int]] = {
    "UPI": (0, 0),
    "CREDIT_CARD": (200, 1800),
    "DEBIT_CARD": (100, 1800),
    "NETBANKING": (150, 1800),
    "WALLET": (150, 1800),
    "INTERNATIONAL": (300, 1800),
}
DEFAULT_RATE = (150, 1800)
# Negotiated merchant overrides exist only on the v2 card (see fee_rates.yaml).
MERCHANT_RATES_V2: dict[tuple[str, str], tuple[int, int]] = {
    ("merch_001", "CREDIT_CARD"): (180, 1800),
    ("merch_demo", "CREDIT_CARD"): (190, 1800),
}
CARD_BOUNDARY = "2025-04-01"  # v1: [2024-01-01, 2025-03-31], v2: [2025-04-01, ...)

# (lag_days, late_sla_days) per provider — mirrors config/providers.yaml.
PROVIDER_WINDOWS: dict[str, tuple[int, int]] = {
    "razorpay": (2, 7),
    "cashfree": (1, 7),
    "payu": (3, 7),
    "upi_npci": (1, 3),
}
DEFAULT_WINDOW = (2, 7)

MERCHANTS = (
    "merch_001",
    "merch_demo",
    "merch_101",
    "merch_102",
    "merch_103",
    "merch_104",
    "merch_105",
    "merch_106",
)
INSTRUMENTS = tuple(INSTRUMENT_RATES)
_PROVIDERS = tuple(PROVIDER_WINDOWS)

SETTLEMENT_COLS = [
    "bank_ref_id",
    "transaction_id",
    "settled_amount_paise",
    "settlement_date",
    "instrument_type",
    "merchant_id",
    "fee_paise",
    "gst_paise",
    "settlement_id",
    "utr",
    "currency",
    "gross_amount_paise",
    "provider",
]
WEBHOOK_COLS = ["transaction_id", "amount_paise", "day", "merchant_id", "instrument_type"]
BANK_COLS = [
    "transaction_id",
    "link_tx",
    "amount_paise",
    "day",
    "merchant_id",
    "instrument_type",
    "utr",
]
TRUTH_COLS = [
    "truth_id",
    "true_transaction_id",
    "observed_webhook_id",
    "observed_settlement_id",
    "provider",
    "merchant_id",
    "instrument_type",
    "gross_paise",
    "fee_paise",
    "gst_paise",
    "net_paise",
    "currency",
    "webhook_date",
    "settlement_date",
    "batch_date",
    "fault_type",
    "fault_detail",
    "expected_final_status",
]

PROFILES: dict[str, dict[str, float]] = {
    "clean": {},
    "realistic": {
        "F1_id_typo": 0.008,
        "F2_id_truncation": 0.004,
        "F3_missing_webhook": 0.010,
        "F4_missing_bank": 0.006,
        "F5_late_boundary": 0.006,
        "F6_duplicate_redelivery": 0.008,
        "F7_split_instalment": 0.006,
        "F8_amount_noise": 0.008,
        "F9_rate_card_change": 0.002,
        "F10_currency_mismatch": 0.002,
        "F11_bank_no_link": 0.006,
        "F12_schema_drift": 0.002,
    },
    "stressed": {
        "F1_id_typo": 0.04,
        "F2_id_truncation": 0.02,
        "F3_missing_webhook": 0.05,
        "F4_missing_bank": 0.03,
        "F5_late_boundary": 0.03,
        "F6_duplicate_redelivery": 0.04,
        "F7_split_instalment": 0.03,
        "F8_amount_noise": 0.04,
        "F9_rate_card_change": 0.01,
        "F10_currency_mismatch": 0.01,
        "F11_bank_no_link": 0.03,
        "F12_schema_drift": 0.01,
    },
    "adversarial": {
        "F1_id_typo": 0.09,
        "F2_id_truncation": 0.05,
        "F3_missing_webhook": 0.11,
        "F4_missing_bank": 0.07,
        "F5_late_boundary": 0.07,
        "F6_duplicate_redelivery": 0.09,
        "F7_split_instalment": 0.07,
        "F8_amount_noise": 0.09,
        "F9_rate_card_change": 0.02,
        "F10_currency_mismatch": 0.02,
        "F11_bank_no_link": 0.06,
        "F12_schema_drift": 0.02,
    },
}


@dataclass(frozen=True)
class BenchmarkConfig:
    n: int = 1000
    seed: int = 1
    profile: str = "realistic"
    period_start: str = "2025-03-25"
    period_days: int = 11
    batch_date: str = "2025-04-05"
    tolerance_paise: int = 1
    fault_probs: dict[str, float] | None = field(default=None)
    # None = the shipped MERCHANTS pool (existing seeds byte-identical). A
    # disjoint pool (e.g. merch_201..) drives unseen-merchant evaluation;
    # F9's forced merchant then becomes pool[0] instead of merch_001.
    merchant_pool: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        if self.merchant_pool is not None:
            pool = tuple(self.merchant_pool)
            if not pool or any(not isinstance(m, str) or not m for m in pool):
                raise ValueError(f"merchant_pool must be non-empty strings: {self.merchant_pool!r}")
            object.__setattr__(self, "merchant_pool", pool)

    def merchants(self) -> tuple[str, ...]:
        return self.merchant_pool if self.merchant_pool is not None else MERCHANTS

    def resolved_probs(self) -> dict[str, float]:
        if self.fault_probs is not None:
            return dict(self.fault_probs)
        if self.profile not in PROFILES:
            raise ValueError(f"unknown profile {self.profile!r}; choices: {sorted(PROFILES)}")
        return dict(PROFILES[self.profile])


def version_for_date(settlement_date: str) -> str:
    return "v1" if settlement_date < CARD_BOUNDARY else "v2"


def _bps(amount_paise: int, bps: int) -> int:
    """Half away from zero, matching the documented bps rounding rule."""
    if amount_paise >= 0:
        return (amount_paise * bps + 5000) // 10000
    return -((-amount_paise * bps + 5000) // 10000)


def fee_gst_net(
    gross_paise: int, instrument: str, merchant: str, version: str
) -> tuple[int, int, int]:
    rate = None
    if version == "v2":
        rate = MERCHANT_RATES_V2.get((merchant, instrument))
    if rate is None:
        rate = INSTRUMENT_RATES.get(instrument, DEFAULT_RATE)
    mdr_bps, gst_bps = rate
    fee = _bps(gross_paise, mdr_bps)
    gst = _bps(fee, gst_bps) if gst_bps else 0
    return fee, gst, gross_paise - fee - gst


def _pick_fault(rng: random.Random, probs: dict[str, float]) -> str:
    total = sum(probs.values())
    if total <= 0 or rng.random() >= total:
        return "clean"
    return rng.choices(list(probs), weights=list(probs.values()))[0]


def _is_generated_id(candidate: str, n: int) -> bool:
    """True iff candidate is f"tx_{i:07d}" for some 1 <= i <= n.

    Equivalent to membership in the full id set without materialising it
    (the set alone would dominate memory at Phase 4 scale). The canonical
    formatting check matters at the 10M boundary, where a mutated id can
    have 8 digits but a leading zero.
    """
    if not candidate.startswith("tx_"):
        return False
    suffix = candidate[3:]
    if not suffix.isdigit():
        return False
    num = int(suffix)
    return 1 <= num <= n and f"tx_{num:07d}" == candidate


def _typo(true_id: str, rng: random.Random, n: int) -> str:
    for _ in range(20):
        pos = rng.randrange(len(true_id))
        ch = true_id[pos]
        if not ch.isdigit():
            continue
        mutated = true_id[:pos] + str((int(ch) + rng.randint(1, 9)) % 10) + true_id[pos + 1 :]
        if mutated != true_id and not _is_generated_id(mutated, n):
            return mutated
    return true_id[:-1] + "X"


def _iter_transaction_rows(
    config: BenchmarkConfig,
) -> Iterator[tuple[list[dict], list[dict], list[dict], dict]]:
    """Yield one transaction's (webhooks, settlements, bank_rows, truth).

    Single RNG stream in the original per-transaction order, so chunked
    consumers are row-identical to the former in-memory generate_dataset.
    """
    probs = config.resolved_probs()
    rng = random.Random(config.seed)  # noqa: S311 -- seeded synthetic data; reproducibility is the point
    start = date.fromisoformat(config.period_start)
    batch = date.fromisoformat(config.batch_date)

    merchants = config.merchants()
    for i in range(1, config.n + 1):
        tx_webhooks: list[dict] = []
        tx_settlements: list[dict] = []
        tx_bank_rows: list[dict] = []
        true_id = f"tx_{i:07d}"
        provider = rng.choices(_PROVIDERS, weights=[0.4, 0.25, 0.2, 0.15])[0]
        merchant = rng.choice(merchants)
        instrument = rng.choices(INSTRUMENTS, weights=[0.35, 0.25, 0.15, 0.10, 0.10, 0.05])[0]
        gross = rng.randint(100, 500_000)
        txn_date = start + timedelta(days=rng.randint(0, config.period_days - 1))
        fault = _pick_fault(rng, probs)

        settlement_date = txn_date
        detail = ""
        expected = "MATCHED"
        webhook_id = true_id
        emit_webhook = True
        emit_bank = True
        bank_link = true_id
        settled_delta = 0
        observed_fee: tuple[int, int] | None = None  # (fee, gst) written on settlement rows
        currency = "INR"

        if fault == "F9_rate_card_change":
            # merchants[0] is merch_001 on the default pool, so default
            # outputs are unchanged; disjoint pools stay disjoint.
            merchant, instrument = merchants[0], "CREDIT_CARD"
            settlement_date = max(txn_date, date(2025, 4, 1))
            detail = "settled priced on v1 standard rates inside v2 period"
        elif fault in ("F1_id_typo", "F2_id_truncation", "F3_missing_webhook"):
            # Fresh missing-webhook faults: settlement stays within the
            # provider lag window vs batch, so it cannot age past the SLA
            # sweep. Ageing bands are F5's job.
            lag_days = PROVIDER_WINDOWS.get(provider, DEFAULT_WINDOW)[0]
            settlement_date = batch - timedelta(days=rng.randint(0, lag_days))

        fee, gst, net = fee_gst_net(
            gross, instrument, merchant, version_for_date(settlement_date.isoformat())
        )

        if fault == "F1_id_typo":
            webhook_id = _typo(true_id, rng, config.n)
            detail = f"webhook_id mutated {true_id}->{webhook_id}"
            expected = "EXCEPTION_MISSING_WEBHOOK"
        elif fault == "F2_id_truncation":
            webhook_id = true_id[:-2]
            detail = f"webhook_id truncated {true_id}->{webhook_id}"
            expected = "EXCEPTION_MISSING_WEBHOOK"
        elif fault == "F3_missing_webhook":
            emit_webhook = False
            webhook_id = ""
            detail = "webhook row absent"
            expected = "EXCEPTION_MISSING_WEBHOOK"
        elif fault == "F4_missing_bank":
            emit_bank = False
            detail = "no bank statement row"
            expected = "EXCEPTION_MISSING_BANK_STATEMENT"
        elif fault == "F5_late_boundary":
            lag, sla = PROVIDER_WINDOWS.get(provider, DEFAULT_WINDOW)
            sub = rng.random()
            if sub < 0.4:
                age = lag
            elif sub < 0.7:
                age = rng.randint(lag + 1, sla)
            else:
                age = rng.randint(sla + 1, sla + 5)
            settlement_date = batch - timedelta(days=age)
            fee, gst, net = fee_gst_net(
                gross, instrument, merchant, version_for_date(settlement_date.isoformat())
            )
            emit_webhook = False
            webhook_id = ""
            detail = f"missing webhook; settlement_age_days={age};lag={lag};sla={sla}"
            expected = "EXCEPTION_LATE_UNRESOLVED" if age > sla else "EXCEPTION_MISSING_WEBHOOK"
        elif fault == "F8_amount_noise":
            if rng.random() < 0.5:
                settled_delta = rng.choice([-1, 1]) * max(1, config.tolerance_paise)
                band = "within_tolerance"
                expected = "MATCHED"
            else:
                settled_delta = rng.choice([-1, 1]) * rng.randint(50, 5000)
                if net + settled_delta < 1:
                    settled_delta = 50
                band = "beyond_tolerance"
                expected = "EXCEPTION_FEE_MISMATCH"
            detail = f"settled delta {settled_delta:+d} paise; band={band}"
        elif fault == "F9_rate_card_change":
            observed_fee = fee_gst_net(gross, instrument, merchant, "v1")[:2]
            expected = "EXCEPTION_FEE_MISMATCH"
        elif fault == "F10_currency_mismatch":
            currency = "USD"
            detail = "settlement currency USD vs webhook INR"
            expected = "EXCEPTION_CURRENCY_MISMATCH"
        elif fault == "F11_bank_no_link":
            bank_link = ""
            detail = "bank row present without link_tx (fuzzy evidence only)"
        elif fault == "F12_schema_drift":
            detail = "settled_amount_paise observed in rupees decimal (schema drift)"
            expected = "PENDING_RECONCILIATION"

        obs_fee, obs_gst = observed_fee if observed_fee is not None else (fee, gst)
        obs_settled_total = (
            (gross - obs_fee - obs_gst) if fault == "F9_rate_card_change" else net + settled_delta
        )
        utr = f"utr_{i:07d}"
        s_day = settlement_date.isoformat()

        if emit_webhook:
            hook = {
                "transaction_id": webhook_id,
                "amount_paise": gross,
                "day": txn_date.isoformat(),
                "merchant_id": merchant,
                "instrument_type": instrument,
            }
            tx_webhooks.append(hook)
            if fault == "F6_duplicate_redelivery":
                tx_webhooks.append(dict(hook))
                detail = "webhook redelivered identically (2 copies)"

        base_row = {
            "bank_ref_id": f"bnk_{true_id}",
            "transaction_id": true_id,
            "settled_amount_paise": obs_settled_total,
            "settlement_date": s_day,
            "instrument_type": instrument,
            "merchant_id": merchant,
            "fee_paise": obs_fee,
            "gst_paise": obs_gst,
            "settlement_id": f"set_{true_id}",
            "utr": utr,
            "currency": currency,
            "gross_amount_paise": gross,
            "provider": provider,
        }

        def settlement_row(suffix: str, amount, _base=base_row, _tid=true_id) -> dict:
            return {
                **_base,
                "bank_ref_id": f"bnk_{_tid}{suffix}",
                "settled_amount_paise": amount,
                "settlement_id": f"set_{_tid}{suffix}",
            }

        first_settlement_id = f"set_{true_id}"
        if fault == "F7_split_instalment":
            first_amt = rng.randint(1, obs_settled_total - 1)
            tx_settlements.append(settlement_row("", first_amt))
            tx_settlements.append(settlement_row("b", obs_settled_total - first_amt))
            detail = f"settled split into {first_amt} + {obs_settled_total - first_amt} paise"
        elif fault == "F12_schema_drift":
            tx_settlements.append(
                settlement_row("", f"{obs_settled_total // 100}.{obs_settled_total % 100:02d}")
            )
        else:
            tx_settlements.append(settlement_row("", obs_settled_total))

        if emit_bank:
            tx_bank_rows.append(
                {
                    "transaction_id": true_id,
                    "link_tx": bank_link,
                    "amount_paise": obs_settled_total,
                    "day": s_day,
                    "merchant_id": merchant,
                    "instrument_type": instrument,
                    "utr": utr,
                }
            )

        yield (
            tx_webhooks,
            tx_settlements,
            tx_bank_rows,
            {
                "truth_id": f"truth_{i:07d}",
                "true_transaction_id": true_id,
                "observed_webhook_id": webhook_id if emit_webhook else "",
                "observed_settlement_id": first_settlement_id,
                "provider": provider,
                "merchant_id": merchant,
                "instrument_type": instrument,
                "gross_paise": gross,
                "fee_paise": fee,
                "gst_paise": gst,
                "net_paise": net,
                "currency": "INR",
                "webhook_date": txn_date.isoformat() if emit_webhook else "",
                "settlement_date": s_day,
                "batch_date": config.batch_date,
                "fault_type": fault,
                "fault_detail": detail,
                "expected_final_status": expected,
            },
        )


def _empty_chunk() -> dict[str, list[dict]]:
    return {"webhooks": [], "settlements": [], "bank_rows": [], "truth": []}


def iter_dataset_chunks(
    config: BenchmarkConfig, chunk_size: int = 50_000
) -> Iterator[dict[str, list[dict]]]:
    """Yield dataset chunks of ``chunk_size`` transactions, one RNG stream.

    Concatenating all chunks is row-identical to ``generate_dataset``.
    ``chunk_size`` counts transactions (truth rows), not emitted rows.
    """
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive: {chunk_size!r}")
    chunk = _empty_chunk()
    count = 0
    for webhooks, settlements, bank_rows, truth_row in _iter_transaction_rows(config):
        chunk["webhooks"].extend(webhooks)
        chunk["settlements"].extend(settlements)
        chunk["bank_rows"].extend(bank_rows)
        chunk["truth"].append(truth_row)
        count += 1
        if count == chunk_size:
            yield chunk
            chunk = _empty_chunk()
            count = 0
    if count:
        yield chunk


def generate_dataset_chunked(
    config: BenchmarkConfig, chunk_size: int = 50_000
) -> dict[str, list[dict]]:
    ds = _empty_chunk()
    for chunk in iter_dataset_chunks(config, chunk_size=chunk_size):
        for key, rows in chunk.items():
            ds[key].extend(rows)
    return ds


def generate_dataset(config: BenchmarkConfig) -> dict[str, list[dict]]:
    return generate_dataset_chunked(config, chunk_size=max(1, config.n))


def _write_csv(path: str, cols: list[str], rows: list[dict]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def _build_manifest(
    config: BenchmarkConfig, by_fault: dict[str, int], by_status: dict[str, int]
) -> dict:
    manifest = {
        "generator_version": GENERATOR_VERSION,
        "seed": config.seed,
        "profile": config.profile,
        "n": config.n,
        "period_start": config.period_start,
        "batch_date": config.batch_date,
        "tolerance_paise": config.tolerance_paise,
        "fault_probs": config.resolved_probs(),
        "counts_by_fault": by_fault,
        "counts_by_expected_status": by_status,
        "assumptions": {
            "wired_legs": "webhook,settlement,bank",
            "truth_source": "generator fee arithmetic (src/benchmark/generator.py), not pipeline code",
            "evaluator": "offline exact-only reference scorer (src/benchmark/scorer.py)",
        },
        "files": ["webhooks.csv", "settlements.csv", "bank_rows.csv", "truth.csv"],
    }
    if config.merchant_pool is not None:
        manifest["merchant_pool"] = list(config.merchant_pool)
    return manifest


def _write_manifest(manifest: dict, out_dir: str) -> str:
    manifest_path = os.path.join(out_dir, "manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, indent=2, sort_keys=True)
    return manifest_path


def write_dataset(ds: dict[str, list[dict]], config: BenchmarkConfig, out_dir: str) -> str:
    os.makedirs(out_dir, exist_ok=True)
    _write_csv(os.path.join(out_dir, "webhooks.csv"), WEBHOOK_COLS, ds["webhooks"])
    _write_csv(os.path.join(out_dir, "settlements.csv"), SETTLEMENT_COLS, ds["settlements"])
    _write_csv(os.path.join(out_dir, "bank_rows.csv"), BANK_COLS, ds["bank_rows"])
    _write_csv(os.path.join(out_dir, "truth.csv"), TRUTH_COLS, ds["truth"])

    by_fault: dict[str, int] = {}
    by_status: dict[str, int] = {}
    for t in ds["truth"]:
        by_fault[t["fault_type"]] = by_fault.get(t["fault_type"], 0) + 1
        by_status[t["expected_final_status"]] = by_status.get(t["expected_final_status"], 0) + 1
    return _write_manifest(_build_manifest(config, by_fault, by_status), out_dir)


def write_dataset_streaming(config: BenchmarkConfig, out_dir: str, chunk_size: int = 50_000) -> str:
    """Generate chunk-by-chunk and write CSVs incrementally.

    Files (and manifest) are identical to ``write_dataset(generate_dataset(...))``
    for the same config; no full dataset is held in memory.
    """
    os.makedirs(out_dir, exist_ok=True)
    by_fault: dict[str, int] = {}
    by_status: dict[str, int] = {}
    handles = [
        open(os.path.join(out_dir, name), "w", newline="", encoding="utf-8")  # noqa: SIM115
        for name in ("webhooks.csv", "settlements.csv", "bank_rows.csv", "truth.csv")
    ]
    writers = []
    try:
        for fh, cols in zip(
            handles, (WEBHOOK_COLS, SETTLEMENT_COLS, BANK_COLS, TRUTH_COLS), strict=True
        ):
            writer = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
            writer.writeheader()
            writers.append(writer)
        webhook_w, settlement_w, bank_w, truth_w = writers
        for chunk in iter_dataset_chunks(config, chunk_size=chunk_size):
            webhook_w.writerows(chunk["webhooks"])
            settlement_w.writerows(chunk["settlements"])
            bank_w.writerows(chunk["bank_rows"])
            truth_w.writerows(chunk["truth"])
            for t in chunk["truth"]:
                by_fault[t["fault_type"]] = by_fault.get(t["fault_type"], 0) + 1
                status = t["expected_final_status"]
                by_status[status] = by_status.get(status, 0) + 1
    finally:
        for fh in handles:
            fh.close()
    return _write_manifest(_build_manifest(config, by_fault, by_status), out_dir)


def sample_audit_rows(truth: list[dict], n: int = 200, seed: int = 42) -> list[dict]:
    """Deterministic hand-audit sample with blank auditor columns appended."""
    rng = random.Random(seed)  # noqa: S311 -- seeded audit sampling, not security-sensitive
    picked = rng.sample(truth, min(n, len(truth)))
    return [{**row, "auditor_verdict": "", "auditor_notes": ""} for row in picked]
