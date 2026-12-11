"""make_figures regenerates Phase 3/4 figures from archived JSONs only.

Fixtures mirror the real structures in results/ (subset of fields the
script reads). No Spark, no repo results dir: generation runs into tmp.
"""

from __future__ import annotations

import importlib.util
import json
import xml.etree.ElementTree as ET
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "make_figures.py"
_spec = importlib.util.spec_from_file_location("make_figures", _SCRIPT)
make_figures = importlib.util.module_from_spec(_spec)
assert _spec.loader is not None
_spec.loader.exec_module(make_figures)

HOSTILE = "<script>alert(1)</script>"


def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def _fixture_results(root: Path) -> Path:
    results = root / "results"
    _write_json(
        results / "phase4" / "paper_scale_summary.json",
        {
            "measured": [
                {
                    "n": 1_000_000,
                    "total_seconds": 10.5,
                    "peak_rss_mb": 100.0,
                    "gen_seconds": 4.0,
                    "write_seconds": 3.0,
                    "score_seconds": 3.5,
                    "metrics": {"false_promotions": 7, "precision": 1.0, "recall": 1.0, "f1": 1.0},
                },
                {
                    "n": 5_000_000,
                    "total_seconds": 20.25,
                    "peak_rss_mb": 300.5,
                    "gen_seconds": 8.0,
                    "write_seconds": 6.0,
                    "score_seconds": 6.25,
                    "metrics": {"false_promotions": 9, "precision": 1.0, "recall": 1.0, "f1": 1.0},
                },
            ]
        },
    )
    _write_json(
        results / "phase4_ablations.json",
        {
            "dataset": {"n": 200000, "seed": 31, "profile": "realistic"},
            "arms": {
                "a_exact_only": {"precision": 0.0, "recall": 0.0, "f1": 0.0, "false_promotions": 0},
                "b_bank_fuzzy": {"precision": 1.0, "recall": 1.0, "f1": 1.0, "false_promotions": 0},
                "c_rules_promotion": {
                    "precision": 0.9902,
                    "recall": 1.0,
                    "f1": 0.9951,
                    "false_promotions": 42,
                },
                "d_logistic_promotion": {
                    "precision": 0.9903,
                    "recall": 1.0,
                    "f1": 0.9951,
                    "false_promotions": 43,
                },
            },
        },
    )
    _write_json(
        results / "matcher_phase3.json",
        {
            "config": {"heldout_seeds": [5, 6, 7], "unseen_seed": 8, "n_per_seed": 20000},
            "kill_gate": {"triggered": True},
            "pooled_seeds_5_7": {
                "exact_only_candidate_rows": {"recall": 0.91},
                "rules_at_target_precision": {"recall": 0.920001},
                "logistic_frozen": {"recall": 0.92},
            },
            "pooled_unseen_merchants": {
                "exact_only_candidate_rows": {"recall": 0.99},
                "rules_at_target_precision": {"recall": 0.98},
                "logistic_frozen": {"recall": 0.98},
            },
        },
    )
    _write_json(
        results / "phase4_pandera_polars.json",
        {
            "rows_timed_valid": 999,
            "speedup_polars_vs_pandas_median": 2.5,
            "pandas_pandera": {"rows_per_sec": 1000.0},
            "polars_pandera": {"rows_per_sec": 2500.0},
        },
    )
    _write_json(
        results / "benchmark" / "stressed_seed1" / "metrics.json",
        {
            "config": {"profile": HOSTILE, "n": 2000, "seed": 1},
            "evaluator": "offline_exact_reference",
            "precision": 1.0,
            "recall": 1.0,
            "f1": 1.0,
            "review_rate": 0.2255,
        },
    )
    _write_json(
        results / "benchmark" / "adversarial_seed1" / "metrics.json",
        {
            "config": {"profile": "adversarial", "n": 2000, "seed": 1},
            "evaluator": "offline_exact_reference",
            "precision": 1.0,
            "recall": 1.0,
            "f1": 1.0,
            "review_rate": 0.504,
        },
    )
    return results


def test_generates_expected_svgs_with_data_labels(tmp_path):
    results = _fixture_results(tmp_path)
    out_dir = tmp_path / "fig"
    assert make_figures.main(["--results-dir", str(results), "--out-dir", str(out_dir)]) == 0
    expected = {
        "fig5_scale_time_rss.svg": ["10.5", "FP 7", "paper_scale_summary.json"],
        "fig6_ablations.svg": ["0.9902", "FP 42", "phase4_ablations.json"],
        "fig7_matcher_phase3_recall.svg": [
            "0.920001",
            "kill gate: logistic &lt;= rules — not enabled",
            "matcher_phase3.json",
        ],
        "fig8_validation_timing.svg": ["2,500", "2.50x speedup", "phase4_pandera_polars.json"],
        "fig9_benchmark_profiles.svg": ["0.2255", "0.5040", "stressed_seed1/metrics.json"],
    }
    for name, labels in expected.items():
        path = out_dir / name
        assert path.exists(), name
        svg = path.read_text(encoding="utf-8")
        assert len(svg) > 500
        ET.fromstring(svg)  # noqa: S314 - our own generated SVG, checking well-formedness
        for label in labels:
            assert label in svg, f"{label!r} not in {name}"


def test_hostile_profile_name_is_escaped(tmp_path):
    results = _fixture_results(tmp_path)
    out_dir = tmp_path / "fig"
    make_figures.generate_figures(results, out_dir, include_legacy=False)
    svg = (out_dir / "fig9_benchmark_profiles.svg").read_text(encoding="utf-8")
    assert HOSTILE not in svg
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in svg


def test_missing_sources_skip_figures_without_crashing(tmp_path, capsys):
    results = tmp_path / "results"
    _write_json(
        results / "benchmark" / "stressed_seed1" / "metrics.json",
        {
            "config": {"profile": "stressed", "n": 2000, "seed": 1},
            "precision": 1.0,
            "recall": 1.0,
            "f1": 1.0,
            "review_rate": 0.2255,
        },
    )
    out_dir = tmp_path / "fig"
    written = make_figures.generate_figures(results, out_dir, include_legacy=False)
    names = {p.name for p in written}
    # realistic_seed1 absent is fine; missing scale/ablation/... only skip theirs.
    assert names == {"fig9_benchmark_profiles.svg"}
    assert not (out_dir / "fig5_scale_time_rss.svg").exists()
    captured = capsys.readouterr()
    assert "warning" in captured.err
