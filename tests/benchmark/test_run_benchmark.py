import csv
import json

from scripts.run_benchmark import main


def test_run_benchmark_clean_writes_metrics_and_audit(tmp_path):
    out = tmp_path / "clean_seed3"
    m = main(["--profile", "clean", "--n", "50", "--seed", "3", "--out", str(out)])
    assert m["precision"] == 1.0 and m["recall"] == 1.0
    assert m["n"] == 50
    saved = json.loads((out / "metrics.json").read_text())
    assert saved["precision"] == 1.0
    assert saved["evaluator"] == "offline_exact_reference"
    with open(out / "audit_sample.csv", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 50  # min(200, n)
    assert {"auditor_verdict", "auditor_notes"} <= set(rows[0])


def test_run_benchmark_realistic_reports_per_fault(tmp_path):
    out = tmp_path / "realistic_seed9"
    m = main(["--profile", "realistic", "--n", "400", "--seed", "9", "--out", str(out)])
    assert m["n"] == 400
    assert "clean" in m["per_fault"]
    assert m["false_match_rate_over_predicted"] >= 0.0
    assert 0.0 <= m["review_rate"] <= 1.0
