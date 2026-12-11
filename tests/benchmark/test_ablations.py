"""Small-n unit tests for the Phase 4 ablation harness (scripts/run_ablations.py)."""

import json
from pathlib import Path

from scripts.run_ablations import (
    candidate_row,
    generate_candidates,
    logistic_decisions,
    run_arms,
)
from src.benchmark.generator import BenchmarkConfig, fee_gst_net, generate_dataset
from src.processing.matcher import LOGISTIC_FEATURES, MatcherConfig

ROOT = Path(__file__).resolve().parents[2]
BATCH = "2025-04-05"
RULES_CFG = MatcherConfig(tau_auto=0.8853333333333334, margin_delta=0.1)
LOGISTIC_CFG = MatcherConfig(tau_auto=0.8598819541038234, margin_delta=0.5)


def _coeffs() -> dict:
    return json.loads((ROOT / "configs" / "matcher_logistic.json").read_text(encoding="utf-8"))


def _net(gross: int) -> int:
    return fee_gst_net(gross, "UPI", "merch_001", "v1")[2]


def _tiny_ds() -> dict:
    """Three settled transactions: clean-matched, missing-bank, id-typo webhook."""
    webhooks, settlements, bank_rows, truth = [], [], [], []

    def add(true_id, webhook_id, gross, *, bank, expected, fault):
        net = _net(gross)
        if webhook_id:
            webhooks.append(
                {
                    "transaction_id": webhook_id,
                    "amount_paise": gross,
                    "day": "2025-04-01",
                    "merchant_id": "merch_001",
                    "instrument_type": "UPI",
                }
            )
        settlements.append(
            {
                "bank_ref_id": f"bnk_{true_id}",
                "transaction_id": true_id,
                "settled_amount_paise": net,
                "settlement_date": "2025-04-01",
                "instrument_type": "UPI",
                "merchant_id": "merch_001",
                "fee_paise": 0,
                "gst_paise": 0,
                "settlement_id": f"set_{true_id}",
                "utr": f"utr_{true_id}",
                "currency": "INR",
                "gross_amount_paise": gross,
                "provider": "razorpay",
            }
        )
        if bank:
            bank_rows.append(
                {
                    "transaction_id": true_id,
                    "link_tx": true_id,
                    "amount_paise": net,
                    "day": "2025-04-01",
                    "merchant_id": "merch_001",
                    "instrument_type": "UPI",
                    "utr": f"utr_{true_id}",
                }
            )
        truth.append(
            {
                "truth_id": f"truth_{true_id}",
                "true_transaction_id": true_id,
                "observed_webhook_id": webhook_id,
                "observed_settlement_id": f"set_{true_id}",
                "provider": "razorpay",
                "merchant_id": "merch_001",
                "instrument_type": "UPI",
                "gross_paise": gross,
                "fee_paise": 0,
                "gst_paise": 0,
                "net_paise": net,
                "currency": "INR",
                "webhook_date": "2025-04-01" if webhook_id else "",
                "settlement_date": "2025-04-01",
                "batch_date": BATCH,
                "fault_type": fault,
                "fault_detail": "",
                "expected_final_status": expected,
            }
        )

    add("tx_0000001", "tx_0000001", 10000, bank=True, expected="MATCHED", fault="clean")
    add(
        "tx_0000002",
        "tx_0000002",
        20000,
        bank=False,
        expected="EXCEPTION_MISSING_BANK_STATEMENT",
        fault="F4_missing_bank",
    )
    add(
        "tx_0000003",
        "tx_0000999",
        30000,
        bank=True,
        expected="EXCEPTION_MISSING_WEBHOOK",
        fault="F1_id_typo",
    )
    return {
        "webhooks": webhooks,
        "settlements": settlements,
        "bank_rows": bank_rows,
        "truth": truth,
    }


def test_arm_metrics_sanity_on_tiny_fixture():
    result = run_arms(
        _tiny_ds(),
        coeffs=_coeffs(),
        rules_config=RULES_CFG,
        logistic_config=LOGISTIC_CFG,
        batch_date=BATCH,
    )
    arms = result["arms"]
    # (a) bank evidence ignored: nothing can be MATCHED without a bank leg.
    assert arms["a_exact_only"]["tp"] == 0
    assert arms["a_exact_only"]["recall"] == 0.0
    # (b) only the clean row is gold-MATCHED and predicted MATCHED.
    assert arms["b_bank_fuzzy"]["tp"] == 1
    assert arms["b_bank_fuzzy"]["fp"] == 0
    assert arms["b_bank_fuzzy"]["precision"] == 1.0
    assert arms["b_bank_fuzzy"]["recall"] == 1.0
    # (c)/(d) promote the true pairs for the missing-bank and typo rows; under
    # the arm-level binary gold (expected_final_status) those are false
    # promotions, so precision drops while TP stays at the one gold MATCHED.
    for key in ("c_rules_promotion", "d_logistic_promotion"):
        assert arms[key]["tp"] == 1
        assert arms[key]["fp"] >= 1
        assert arms[key]["false_promotions"] == arms[key]["fp"]
        assert arms[key]["precision"] < arms["b_bank_fuzzy"]["precision"]
        assert arms[key]["promoted_auto"] >= 1


def _settlement(currency="INR") -> dict:
    return {
        "transaction_id": "tx_0000001",
        "settled_amount_paise": 10000,
        "settlement_date": "2025-04-01",
        "instrument_type": "UPI",
        "merchant_id": "merch_001",
        "currency": currency,
        "provider": "razorpay",
        "utr": "utr_0000001",
    }


def _webhook(currency="INR") -> dict:
    return {
        "transaction_id": "tx_0000001",
        "amount_paise": 10000,
        "day": "2025-04-01",
        "merchant_id": "merch_001",
        "instrument_type": "UPI",
        "currency": currency,
        "provider": "razorpay",
        "utr": "utr_0000001",
    }


def test_logistic_guard_currency_mismatch_never_promoted():
    # Intercept-only coeffs give every candidate a ~1.0 score, so only the
    # decide() hard guard can block promotion.
    coeffs = {
        "intercept": 10.0,
        "feature_order": list(LOGISTIC_FEATURES),
        "coefficients": {f: 0.0 for f in LOGISTIC_FEATURES},
        "means": {f: 0.0 for f in LOGISTIC_FEATURES},
        "stds": {f: 1.0 for f in LOGISTIC_FEATURES},
    }
    mismatch = candidate_row(_settlement(currency="USD"), _webhook(currency="INR"))
    assert mismatch["currency_match"] == 0
    assert mismatch["cards_within_tolerance"] > 0
    assert logistic_decisions([mismatch], coeffs, LOGISTIC_CFG)["tx_0000001"] != "auto"

    no_card = candidate_row(_settlement(), _webhook())
    no_card["cards_within_tolerance"] = 0
    assert logistic_decisions([no_card], coeffs, LOGISTIC_CFG)["tx_0000001"] != "auto"

    # Control: the same perfect candidate with guards satisfied does promote.
    ok = candidate_row(_settlement(), _webhook())
    assert logistic_decisions([ok], coeffs, LOGISTIC_CFG)["tx_0000001"] == "auto"


def test_candidate_blocking_excludes_currency_and_lag():
    # Blocking key includes currency, so a USD settlement never probes INR webhooks.
    assert generate_candidates([_settlement(currency="USD")], [_webhook()], batch_date=BATCH) == []
    far = {**_webhook(), "day": "2025-03-20", "timestamp_utc": "2025-03-20T00:00:00"}
    assert generate_candidates([_settlement()], [far], batch_date=BATCH) == []
    assert len(generate_candidates([_settlement()], [_webhook()], batch_date=BATCH)) == 1


def test_deterministic_seed_reproducibility():
    cfg = BenchmarkConfig(n=80, seed=31, profile="realistic")
    ds1 = generate_dataset(cfg)
    ds2 = generate_dataset(cfg)
    assert ds1 == ds2

    kwargs = {
        "coeffs": _coeffs(),
        "rules_config": RULES_CFG,
        "logistic_config": LOGISTIC_CFG,
        "batch_date": cfg.batch_date,
    }
    first = run_arms(ds1, **kwargs)
    second = run_arms(ds2, **kwargs)
    assert first == second
    assert first["arms"]["b_bank_fuzzy"]["n"] == 80
