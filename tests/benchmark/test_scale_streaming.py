"""Phase 4 scale: chunked generation and streaming scoring must be exact.

Chunked/streaming output is defined as byte/row-identical to the in-memory
path for the same config (single continuing RNG stream). The streaming
scorer's metrics are generator<->scorer consistency, NOT pipeline accuracy.
"""

import csv
import json

import pytest

from src.benchmark.generator import (
    BenchmarkConfig,
    generate_dataset,
    generate_dataset_chunked,
    iter_dataset_chunks,
    write_dataset,
    write_dataset_streaming,
)
from src.benchmark.scorer import (
    iter_predicted_statuses,
    metrics,
    metrics_streaming,
    predict_statuses,
    predict_statuses_streaming,
)


def _concat(chunks):
    out = {"webhooks": [], "settlements": [], "bank_rows": [], "truth": []}
    for chunk in chunks:
        for key in out:
            out[key].extend(chunk[key])
    return out


def test_chunked_matches_unchunked_n2000_chunk500():
    cfg = BenchmarkConfig(n=2000, seed=21, profile="realistic")
    expected = generate_dataset(cfg)
    got = _concat(iter_dataset_chunks(cfg, chunk_size=500))
    for key in ("webhooks", "settlements", "bank_rows", "truth"):
        assert got[key] == expected[key], key
    assert generate_dataset_chunked(cfg, chunk_size=500) == expected


def test_chunked_irregular_and_oversized_chunks():
    cfg = BenchmarkConfig(n=2000, seed=21, profile="realistic")
    expected = generate_dataset(cfg)
    n_chunks = sum(1 for _ in iter_dataset_chunks(cfg, chunk_size=333))
    assert n_chunks == 7  # ceil(2000/333) truth rows per chunk
    assert _concat(iter_dataset_chunks(cfg, chunk_size=333)) == expected
    assert _concat(iter_dataset_chunks(cfg, chunk_size=10_000)) == expected


def test_chunk_size_must_be_positive():
    cfg = BenchmarkConfig(n=10, seed=1, profile="clean")
    with pytest.raises(ValueError):
        list(iter_dataset_chunks(cfg, chunk_size=0))


def test_streaming_written_files_equal_write_dataset(tmp_path):
    cfg = BenchmarkConfig(n=2000, seed=21, profile="realistic")
    plain_dir = tmp_path / "plain"
    stream_dir = tmp_path / "stream"
    write_dataset(generate_dataset(cfg), cfg, str(plain_dir))
    manifest_path = write_dataset_streaming(cfg, str(stream_dir), chunk_size=500)
    assert str(stream_dir / "manifest.json") == manifest_path
    for name in ("webhooks.csv", "settlements.csv", "bank_rows.csv", "truth.csv", "manifest.json"):
        assert (stream_dir / name).read_bytes() == (plain_dir / name).read_bytes(), name


def _read_csv(path):
    with open(path, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def test_streaming_scorer_matches_predict_statuses_n2000(tmp_path):
    cfg = BenchmarkConfig(n=2000, seed=21, profile="realistic")
    ds = generate_dataset(cfg)
    expected = predict_statuses(
        ds["webhooks"],
        ds["settlements"],
        ds["bank_rows"],
        batch_date=cfg.batch_date,
        tolerance_paise=cfg.tolerance_paise,
    )
    write_dataset_streaming(cfg, str(tmp_path), chunk_size=500)
    got = predict_statuses_streaming(
        str(tmp_path / "webhooks.csv"),
        str(tmp_path / "settlements.csv"),
        str(tmp_path / "bank_rows.csv"),
        batch_date=cfg.batch_date,
        tolerance_paise=cfg.tolerance_paise,
    )
    assert got == expected


def test_streaming_metrics_match_in_memory_metrics(tmp_path):
    cfg = BenchmarkConfig(n=2000, seed=21, profile="realistic")
    ds = generate_dataset(cfg)
    expected = metrics(
        ds["truth"],
        predict_statuses(
            ds["webhooks"],
            ds["settlements"],
            ds["bank_rows"],
            batch_date=cfg.batch_date,
            tolerance_paise=cfg.tolerance_paise,
        ),
    )
    write_dataset_streaming(cfg, str(tmp_path), chunk_size=500)
    truth_rows = _read_csv(tmp_path / "truth.csv")
    pred_iter = iter_predicted_statuses(
        str(tmp_path / "webhooks.csv"),
        str(tmp_path / "settlements.csv"),
        str(tmp_path / "bank_rows.csv"),
        batch_date=cfg.batch_date,
        tolerance_paise=cfg.tolerance_paise,
        include_pending=False,
    )
    got = metrics_streaming(iter(truth_rows), pred_iter)
    assert got == expected
    # Generator<->scorer consistency caveat is exercised, not pipeline accuracy.
    payload = json.loads(json.dumps(got))
    assert payload["precision"] == expected["precision"]
    assert payload["per_fault"]["clean"]["recall"] == 1.0
