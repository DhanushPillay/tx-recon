"""Phase 4 scale run: streaming-generate a synthetic dataset, score it streaming.

Generation and CSV writing are timed separately (the chunk iterator is
advanced here, not via ``write_dataset_streaming``, so the two phases can
be measured apart). Scoring streams the written CSVs through
``src.benchmark.scorer``'s streaming scorer -- the offline
exact-reference evaluator, NOT the real pipeline. Its precision/recall are
generator<->scorer consistency on synthetic data, never pipeline accuracy.

Bulk CSVs land in ``--out-dir`` (keep outside git); only the small result
JSON in ``--result`` is meant to be committed.
"""

import argparse
import csv
import json
import os
import time
from pathlib import Path

from src.benchmark.generator import (
    BANK_COLS,
    SETTLEMENT_COLS,
    TRUTH_COLS,
    WEBHOOK_COLS,
    BenchmarkConfig,
    _build_manifest,
    _write_manifest,
    iter_dataset_chunks,
)
from src.benchmark.scorer import iter_predicted_statuses, metrics_streaming

CAVEAT = (
    "Scores are generator<->scorer consistency for the offline exact-reference "
    "scorer on synthetic generator data, NOT pipeline accuracy."
)


def _windows_peak_rss_mb() -> float | None:
    try:
        import ctypes
        import ctypes.wintypes

        class ProcessMemoryCounters(ctypes.Structure):
            _fields_ = [
                ("cb", ctypes.wintypes.DWORD),
                ("PageFaultCount", ctypes.wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        counters = ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        # Without restype=c_void_p the pseudo-handle (-1) is truncated to a
        # 32-bit int and the call fails; K32GetProcessMemoryInfo is the
        # current kernel32 export of psapi's GetProcessMemoryInfo.
        kernel32 = ctypes.windll.kernel32
        kernel32.GetCurrentProcess.restype = ctypes.c_void_p
        get_info = kernel32.K32GetProcessMemoryInfo
        get_info.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(ProcessMemoryCounters),
            ctypes.c_size_t,
        ]
        get_info.restype = ctypes.wintypes.BOOL
        ok = get_info(kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb)
        return counters.PeakWorkingSetSize / (1024 * 1024) if ok else None
    except Exception:
        return None


def peak_rss_mb() -> tuple[float, str]:
    """(peak RSS MiB, how measured) for this process so far."""
    if os.name == "nt":
        peak = _windows_peak_rss_mb()
        if peak is not None:
            return peak, (
                "ProcessMemoryCounters.PeakWorkingSetSize via kernel32 "
                "K32GetProcessMemoryInfo, sampled at end of scoring (OS-tracked peak)"
            )
    try:
        import resource

        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        # Linux reports KiB, macOS bytes.
        mb = rss / 1024 if os.uname().sysname == "Linux" else rss / (1024 * 1024)
        return mb, "resource.getrusage(RUSAGE_SELF).ru_maxrss"
    except Exception:
        try:
            import psutil

            rss = psutil.Process().memory_info().rss
            return rss / (1024 * 1024), "psutil current RSS sampled at end (no peak available)"
        except Exception:
            return 0.0, "unavailable on this platform"


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--n", type=int, required=True)
    parser.add_argument("--seed", type=int, default=21)
    parser.add_argument("--profile", default="realistic")
    parser.add_argument("--out-dir", required=True, help="bulk CSV output dir (outside git)")
    parser.add_argument("--result", required=True, help="result JSON path")
    parser.add_argument("--chunk-size", type=int, default=50_000)
    args = parser.parse_args(argv)

    config = BenchmarkConfig(n=args.n, seed=args.seed, profile=args.profile)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    gen_seconds = 0.0
    write_seconds = 0.0
    by_fault: dict[str, int] = {}
    by_status: dict[str, int] = {}
    handles = []
    try:
        writers = []
        for name, cols in (
            ("webhooks.csv", WEBHOOK_COLS),
            ("settlements.csv", SETTLEMENT_COLS),
            ("bank_rows.csv", BANK_COLS),
            ("truth.csv", TRUTH_COLS),
        ):
            fh = (out_dir / name).open("w", newline="", encoding="utf-8")
            handles.append(fh)
            writer = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
            writer.writeheader()
            writers.append(writer)
        webhook_w, settlement_w, bank_w, truth_w = writers
        chunk_iter = iter_dataset_chunks(config, chunk_size=args.chunk_size)
        while True:
            start = time.perf_counter()
            try:
                chunk = next(chunk_iter)
            except StopIteration:
                break
            gen_seconds += time.perf_counter() - start
            start = time.perf_counter()
            webhook_w.writerows(chunk["webhooks"])
            settlement_w.writerows(chunk["settlements"])
            bank_w.writerows(chunk["bank_rows"])
            truth_w.writerows(chunk["truth"])
            for t in chunk["truth"]:
                by_fault[t["fault_type"]] = by_fault.get(t["fault_type"], 0) + 1
                status = t["expected_final_status"]
                by_status[status] = by_status.get(status, 0) + 1
            write_seconds += time.perf_counter() - start
    finally:
        for fh in handles:
            fh.close()
    _write_manifest(_build_manifest(config, by_fault, by_status), str(out_dir))

    start = time.perf_counter()
    with (out_dir / "truth.csv").open(newline="", encoding="utf-8") as truth_fh:
        pred_iter = iter_predicted_statuses(
            str(out_dir / "webhooks.csv"),
            str(out_dir / "settlements.csv"),
            str(out_dir / "bank_rows.csv"),
            batch_date=config.batch_date,
            tolerance_paise=config.tolerance_paise,
            include_pending=False,
        )
        scored = metrics_streaming(csv.DictReader(truth_fh), pred_iter)
    score_seconds = time.perf_counter() - start

    peak_mb, how = peak_rss_mb()
    result = {
        "n": config.n,
        "seed": config.seed,
        "profile": config.profile,
        "complete": True,
        "chunk_size": args.chunk_size,
        "gen_seconds": round(gen_seconds, 3),
        "write_seconds": round(write_seconds, 3),
        "score_seconds": round(score_seconds, 3),
        "peak_rss_mb": round(peak_mb, 1),
        "peak_rss_how_measured": how,
        "evaluator": "offline_exact_reference_streaming_scorer (src/benchmark/scorer.py)",
        "caveat": CAVEAT,
        "metrics": scored,
        "per_fault": scored["per_fault"],
        "per_fault_recall": {k: v["recall"] for k, v in scored["per_fault"].items()},
    }
    result_path = Path(args.result)
    result_path.parent.mkdir(parents=True, exist_ok=True)
    with result_path.open("w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2, sort_keys=True)
    print(
        f"n={config.n} seed={config.seed} profile={config.profile} "
        f"gen={result['gen_seconds']}s write={result['write_seconds']}s "
        f"score={result['score_seconds']}s peak_rss_mb={result['peak_rss_mb']} "
        f"precision={scored['precision']:.4f} recall={scored['recall']:.4f} "
        f"f1={scored['f1']:.4f} false_promotions={scored['false_promotions']} "
        f"review_rate={scored['review_rate']:.4f}"
    )
    return result


if __name__ == "__main__":
    main()
