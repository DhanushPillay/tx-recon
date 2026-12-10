"""Generate a fault-injected benchmark dataset, score it, write metrics.

Phase 1 evaluator is the offline exact-reference scorer in
``src.benchmark.scorer`` (see its docstring); the real-pipeline path lands
in Phase 4 scale runs. Truth is written by the generator before mutation
and is never read by the scorer.
"""

import argparse
import csv
import json
from pathlib import Path

from src.benchmark.generator import (
    TRUTH_COLS,
    BenchmarkConfig,
    generate_dataset,
    sample_audit_rows,
    write_dataset,
)
from src.benchmark.scorer import metrics, predict_statuses

AUDIT_COLS = [*TRUTH_COLS, "auditor_verdict", "auditor_notes"]


def _write_audit_sample(rows: list[dict], path: Path) -> None:
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=AUDIT_COLS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--profile", default="realistic", choices=["clean", "realistic", "stressed", "adversarial"]
    )
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--n", type=int, default=1000)
    parser.add_argument("--out", required=True, help="output directory for dataset + metrics")
    parser.add_argument("--audit-sample", type=int, default=200)
    parser.add_argument("--tolerance", type=int, default=1, help="fee tolerance in paise")
    args = parser.parse_args(argv)

    config = BenchmarkConfig(
        n=args.n,
        seed=args.seed,
        profile=args.profile,
        tolerance_paise=args.tolerance,
    )
    ds = generate_dataset(config)
    out_dir = Path(args.out)
    write_dataset(ds, config, out_dir)

    pred = predict_statuses(
        ds["webhooks"],
        ds["settlements"],
        ds["bank_rows"],
        batch_date=config.batch_date,
        tolerance_paise=config.tolerance_paise,
    )
    result = metrics(ds["truth"], pred)
    result["evaluator"] = "offline_exact_reference"
    result["config"] = {
        "profile": config.profile,
        "seed": config.seed,
        "n": config.n,
        "tolerance_paise": config.tolerance_paise,
        "batch_date": config.batch_date,
    }
    with (out_dir / "metrics.json").open("w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2, sort_keys=True)

    _write_audit_sample(
        sample_audit_rows(ds["truth"], n=args.audit_sample), out_dir / "audit_sample.csv"
    )

    print(
        f"profile={config.profile} seed={config.seed} n={config.n} "
        f"precision={result['precision']:.4f} recall={result['recall']:.4f} "
        f"f1={result['f1']:.4f} false_promotions={result['false_promotions']} "
        f"review_rate={result['review_rate']:.4f}"
    )
    return result


if __name__ == "__main__":
    main()
