"""tx-recon v2 fault-injection benchmark: generator, truth, offline scorer."""

from src.benchmark.generator import (
    PROFILES,
    BenchmarkConfig,
    generate_dataset,
    sample_audit_rows,
    write_dataset,
)

__all__ = ["PROFILES", "BenchmarkConfig", "generate_dataset", "sample_audit_rows", "write_dataset"]
