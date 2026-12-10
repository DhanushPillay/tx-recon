import csv
import json

import pytest

from src.benchmark.generator import (
    BenchmarkConfig,
    generate_dataset,
    sample_audit_rows,
    write_dataset,
)
from src.benchmark.scorer import metrics, predict_statuses

REQUIRED_TRUTH_COLS = {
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
}


def _gen(**kw):
    return generate_dataset(BenchmarkConfig(**kw))


def test_clean_profile_all_matched_and_arithmetic():
    ds = _gen(n=50, seed=3, profile="clean")
    assert len(ds["truth"]) == 50
    for t in ds["truth"]:
        assert t["fault_type"] == "clean"
        assert t["expected_final_status"] == "MATCHED"
        assert t["gross_paise"] - t["fee_paise"] - t["gst_paise"] == t["net_paise"]
    # Independent spot-check: standard CREDIT_CARD fee is 200bps, GST 18% half-up.
    for t in ds["truth"]:
        if t["instrument_type"] == "CREDIT_CARD" and t["merchant_id"] not in (
            "merch_001",
            "merch_demo",
        ):
            fee = (t["gross_paise"] * 200 + 5000) // 10000
            gst = (fee * 1800 + 5000) // 10000
            assert (t["fee_paise"], t["gst_paise"]) == (fee, gst)
            break


def test_deterministic_per_seed():
    a = _gen(n=40, seed=7, profile="realistic")
    b = _gen(n=40, seed=7, profile="realistic")
    c = _gen(n=40, seed=8, profile="realistic")
    assert a["truth"] == b["truth"]
    assert a["webhooks"] == b["webhooks"]
    assert a["truth"] != c["truth"]


@pytest.mark.parametrize(
    "fault,expected",
    [
        ("F1_id_typo", {"EXCEPTION_MISSING_WEBHOOK"}),
        ("F2_id_truncation", {"EXCEPTION_MISSING_WEBHOOK"}),
        ("F3_missing_webhook", {"EXCEPTION_MISSING_WEBHOOK"}),
        ("F4_missing_bank", {"EXCEPTION_MISSING_BANK_STATEMENT"}),
        ("F6_duplicate_redelivery", {"MATCHED"}),
        ("F7_split_instalment", {"MATCHED"}),
        ("F9_rate_card_change", {"EXCEPTION_FEE_MISMATCH"}),
        ("F10_currency_mismatch", {"EXCEPTION_CURRENCY_MISMATCH"}),
        ("F11_bank_no_link", {"MATCHED"}),
        ("F12_schema_drift", {"PENDING_RECONCILIATION"}),
    ],
)
def test_forced_fault_expected_statuses(fault, expected):
    ds = _gen(n=20, seed=11, profile="custom", fault_probs={fault: 1.0})
    assert {t["fault_type"] for t in ds["truth"]} == {fault}
    assert {t["expected_final_status"] for t in ds["truth"]} <= expected


def test_amount_noise_bands():
    ds = _gen(n=60, seed=5, profile="custom", fault_probs={"F8_amount_noise": 1.0})
    statuses = {t["expected_final_status"] for t in ds["truth"]}
    assert statuses == {"MATCHED", "EXCEPTION_FEE_MISMATCH"}


def test_late_boundary_bands():
    ds = _gen(n=60, seed=5, profile="custom", fault_probs={"F5_late_boundary": 1.0})
    assert {t["expected_final_status"] for t in ds["truth"]} <= {
        "EXCEPTION_MISSING_WEBHOOK",
        "EXCEPTION_LATE_UNRESOLVED",
    }
    assert any(t["expected_final_status"] == "EXCEPTION_LATE_UNRESOLVED" for t in ds["truth"])


def test_split_instalments_sum_to_net():
    ds = _gen(n=20, seed=2, profile="custom", fault_probs={"F7_split_instalment": 1.0})
    for t in ds["truth"]:
        rows = [s for s in ds["settlements"] if s["transaction_id"] == t["true_transaction_id"]]
        assert len(rows) == 2
        assert sum(int(r["settled_amount_paise"]) for r in rows) == t["net_paise"]


def test_missing_and_bank_absences():
    ds3 = _gen(n=10, seed=2, profile="custom", fault_probs={"F3_missing_webhook": 1.0})
    hook_ids = {w["transaction_id"] for w in ds3["webhooks"]}
    assert all(t["observed_webhook_id"] == "" for t in ds3["truth"])
    assert not ({t["true_transaction_id"] for t in ds3["truth"]} & hook_ids)

    ds4 = _gen(n=10, seed=2, profile="custom", fault_probs={"F4_missing_bank": 1.0})
    linked = {b["link_tx"] for b in ds4["bank_rows"]}
    assert not ({t["true_transaction_id"] for t in ds4["truth"]} & linked)


def test_f9_uses_wrong_rate_card():
    ds = _gen(n=10, seed=2, profile="custom", fault_probs={"F9_rate_card_change": 1.0})
    for t in ds["truth"]:
        assert t["merchant_id"] == "merch_001" and t["instrument_type"] == "CREDIT_CARD"
        rows = [s for s in ds["settlements"] if s["transaction_id"] == t["true_transaction_id"]]
        observed = int(rows[0]["settled_amount_paise"])
        assert observed != t["net_paise"]
        # Observed settled was priced at v1 standard 200bps; truth at negotiated 180bps.
        fee_v1 = (t["gross_paise"] * 200 + 5000) // 10000
        gst_v1 = (fee_v1 * 1800 + 5000) // 10000
        assert observed == t["gross_paise"] - fee_v1 - gst_v1


def test_truth_columns_present():
    ds = _gen(n=5, seed=1, profile="realistic")
    assert set(ds["truth"][0]) >= REQUIRED_TRUTH_COLS


def test_write_dataset_files(tmp_path):
    cfg = BenchmarkConfig(n=30, seed=4, profile="realistic")
    ds = generate_dataset(cfg)
    out = write_dataset(ds, cfg, str(tmp_path))
    with open(tmp_path / "truth.csv", newline="") as fh:
        header = set(next(csv.reader(fh)))
    assert header >= REQUIRED_TRUTH_COLS
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest["seed"] == 4 and manifest["profile"] == "realistic"
    assert manifest["n"] == 30
    for name in ("webhooks.csv", "settlements.csv", "bank_rows.csv"):
        assert (tmp_path / name).exists()
    assert str(tmp_path / "manifest.json") == out


def test_scorer_clean_perfect_metrics():
    cfg = BenchmarkConfig(n=50, seed=3, profile="clean")
    ds = generate_dataset(cfg)
    pred = predict_statuses(
        ds["webhooks"], ds["settlements"], ds["bank_rows"], batch_date=cfg.batch_date
    )
    m = metrics(ds["truth"], pred)
    assert m["precision"] == 1.0 and m["recall"] == 1.0 and m["f1"] == 1.0
    assert m["per_fault"]["clean"]["recall"] == 1.0


def test_scorer_per_fault_recall_on_realistic():
    cfg = BenchmarkConfig(n=400, seed=9, profile="realistic")
    ds = generate_dataset(cfg)
    pred = predict_statuses(
        ds["webhooks"], ds["settlements"], ds["bank_rows"], batch_date=cfg.batch_date
    )
    m = metrics(ds["truth"], pred)
    for fault in ("F3_missing_webhook", "F4_missing_bank", "F10_currency_mismatch"):
        if fault in m["per_fault"]:
            assert m["per_fault"][fault]["recall"] == 1.0
    assert m["false_promotions"] == 0


def test_audit_sample_deterministic_unique():
    ds = _gen(n=1000, seed=1, profile="realistic")
    sample = sample_audit_rows(ds["truth"], 200, seed=42)
    assert len(sample) == 200
    assert len({r["truth_id"] for r in sample}) == 200
    assert sample == sample_audit_rows(ds["truth"], 200, seed=42)
    assert {"auditor_verdict", "auditor_notes"} <= set(sample[0])


def test_profiles_fault_fraction_ordering():
    def frac(profile):
        ds = _gen(n=500, seed=6, profile=profile)
        return sum(t["fault_type"] != "clean" for t in ds["truth"]) / 500

    assert frac("clean") == 0.0
    assert frac("adversarial") > frac("stressed") > frac("realistic") > 0.0


def test_merchant_pool_none_is_the_default_pool():
    default = _gen(n=120, seed=1, profile="realistic")
    explicit = generate_dataset(
        BenchmarkConfig(n=120, seed=1, profile="realistic", merchant_pool=None)
    )
    assert explicit == default


def test_merchant_pool_override_is_disjoint_everywhere():
    pool = ("merch_201", "merch_202", "merch_203")
    ds = _gen(n=300, seed=5, profile="realistic", merchant_pool=pool)
    assert {s["merchant_id"] for s in ds["settlements"]} <= set(pool)
    assert {w["merchant_id"] for w in ds["webhooks"]} <= set(pool)
    assert {t["merchant_id"] for t in ds["truth"]} <= set(pool)
    # F9's forced merchant follows the pool, so even forced rows stay disjoint.
    assert {t["merchant_id"] for t in ds["truth"] if t["fault_type"] == "F9_rate_card_change"} <= (
        set(pool)
    )


def test_merchant_pool_rejects_empty_or_blank():
    with pytest.raises(ValueError):
        BenchmarkConfig(merchant_pool=())
    with pytest.raises(ValueError):
        BenchmarkConfig(merchant_pool=("",))


def test_merchant_pool_manifest_only_when_overridden(tmp_path):
    cfg = BenchmarkConfig(n=20, seed=1, profile="clean", merchant_pool=("merch_201",))
    write_dataset(generate_dataset(cfg), cfg, str(tmp_path / "pooled"))
    pooled = json.loads((tmp_path / "pooled" / "manifest.json").read_text())
    assert pooled["merchant_pool"] == ["merch_201"]

    plain_cfg = BenchmarkConfig(n=20, seed=1, profile="clean")
    write_dataset(generate_dataset(plain_cfg), plain_cfg, str(tmp_path / "plain"))
    plain = json.loads((tmp_path / "plain" / "manifest.json").read_text())
    assert "merchant_pool" not in plain
