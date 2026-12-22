"""Exercise the bank (MT940) leg end to end on the shipped 10k sample.

Run A reconciles with no statement file (bank leg skipped, bank_statement=0).
Run B reseeds the table, adds a statement covering ~80% of settlements, and
reconciles again: matched rows with no bank evidence must demote to
EXCEPTION_MISSING_BANK_STATEMENT, nothing else may move.

Catalog note: no Nessie/MinIO server is needed. spark.catalog "nessie" here is
an Iceberg HadoopCatalog over local files, so the MERGE and bank-leg SQL run
exactly as they would under Nessie; only the catalog backend differs. This is
an experiment harness, not a pipeline change.

Usage: .venv\\Scripts\\python.exe -m scripts.bank_leg_experiment
"""

import csv
import json
import os
import sys
import tempfile

# Workers must run the venv interpreter (3.11). PATH's python is 3.13, which
# pyspark 3.5 does not support: its workers die mid-task with WinError 10038.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Must be set before Settings is built: local file warehouse, no SLO raise,
# no late-ageing of the 2010 sample rows, no match-rate gate.
os.environ.pop("SPARK_HOME", None)  # else Spark loads C:\spark jars (parquet 1.13)
os.environ.setdefault("BENCH_MODE", "local")
os.environ.setdefault("STRICT_SLO", "0")
os.environ.setdefault("LATE_SLA_DAYS", "100000")
os.environ.setdefault("MATCH_RATE_SLO", "0.0")

BATCH_DATE = "2010-01-04"  # max settlement_date in the sample
STEM = BATCH_DATE.replace("-", "")
# Prefix of the sample used per run; 0 means the whole file. Smaller prefixes
# make debug iterations faster.
LIMIT = int(os.environ.get("BANKEXP_LIMIT", "3000"))

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, "data")
SAMPLE_SETTLEMENT = os.path.join(DATA_DIR, "samples", "real_10k_settlement.csv")
SAMPLE_HOOKS = os.path.join(DATA_DIR, "samples", "real_10k_hooks.csv")
CURATED = os.path.join(DATA_DIR, f"curated_settlement_{STEM}.csv")
STA_PATH = os.path.join(DATA_DIR, f"statement_{STEM}.sta")
OUT_PATH = os.path.join(ROOT, "results", "bank_leg_experiment.json")

INSERT_COLS = (
    "transaction_id, amount_paise, gateway_status, timestamp_utc, merchant_id, "
    "processing_run_id, reconciliation_status, bank_ref_id, ingested_at, "
    "instrument_type, duplicate_mutation_count, last_duplicate_at, currency, "
    "provider, utr, match_method, match_score, score_margin"
)


def _q(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _settlement_rows() -> list[dict]:
    with open(SAMPLE_SETTLEMENT, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    return rows[:LIMIT] if LIMIT > 0 else rows


def seed_hooks(spark, table: str) -> int:
    txids = {r["transaction_id"] for r in _settlement_rows()}
    with open(SAMPLE_HOOKS, newline="", encoding="utf-8") as fh:
        rows = [r for r in csv.DictReader(fh) if r["transaction_id"] in txids]
    for i in range(0, len(rows), 500):
        vals = ",".join(
            f"({_q(r['transaction_id'])}, {int(r['amount_paise'])}, 'SUCCESS', "
            f"{_q(r['day'] + 'T00:00:00')}, {_q(r['merchant_id'])}, 'bankexp', "
            f"'PENDING_RECONCILIATION', NULL, current_timestamp(), "
            f"{_q(r['instrument_type'])}, NULL, NULL, 'INR', NULL, NULL, NULL, "
            "CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE))"
            for r in rows[i : i + 500]
        )
        spark.sql(f"INSERT INTO {table} ({INSERT_COLS}) VALUES {vals}")  # noqa: S608 -- table from settings, values from local sample CSV
    return len(rows)


def write_curated() -> int:
    from src.adapters.settlement import CANONICAL_COLS

    rows = _settlement_rows()
    with open(CURATED, "w", newline="", encoding="utf-8") as out:
        w = csv.DictWriter(out, fieldnames=CANONICAL_COLS)
        w.writeheader()
        for r in rows:
            w.writerow(
                {c: r.get(c, "") or ("gateway" if c == "provider" else "") for c in CANONICAL_COLS}
            )
    return len(rows)


def write_statement_subset(frac_mod: int = 5) -> tuple[int, int]:
    """Statement lines for settlements with int(transaction_id) % frac_mod != 0 (~80%)."""
    from src.adapters.build_bank_statement import build_bank_statement

    rows = _settlement_rows()
    keep = [r for r in rows if int(r["transaction_id"]) % frac_mod != 0]
    fd, tmp = tempfile.mkstemp(suffix=".csv", prefix="bank_subset_")
    try:
        with os.fdopen(fd, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
            w.writeheader()
            w.writerows(keep)
        lines = build_bank_statement(tmp, STA_PATH)
    finally:
        os.unlink(tmp)
    return lines, len(keep)


def _jars_csv() -> str:
    jars_dir = os.environ.get("TXRECON_JARS_DIR", "")
    if not jars_dir or not os.path.isdir(jars_dir):
        return ""
    import glob

    jars = sorted(glob.glob(os.path.join(jars_dir, "*.jar")))
    # file: URIs required: bare C:/ paths make Hadoop parse scheme "C".
    return ",".join("file:///" + j.replace("\\", "/").lstrip("/") for j in jars)


def build_spark(settings):
    from pyspark.sql import SparkSession

    warehouse = os.path.join(tempfile.gettempdir(), "tx-recon-bankexp")
    wh_uri = "file:///" + warehouse.replace("\\", "/").lstrip("/")
    builder = (
        SparkSession.builder.appName("BankLegExperiment")
        .master(os.environ.get("BANKEXP_MASTER", "local[4]"))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.hadoop.HadoopCatalog")
        .config("spark.sql.catalog.nessie.warehouse", wh_uri)
        .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.local.ip", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "32")
        # Local mode defaults maxFailures to 1, so a single transient
        # loopback reset aborts the job. Retry a few times instead.
        .config("spark.task.maxFailures", "4")
        .config("spark.shuffle.io.maxRetries", "6")
        .config("spark.driver.memory", "4g")
        .config("spark.ui.enabled", "false")
    )
    jars_csv = _jars_csv()
    if jars_csv:
        builder = builder.config("spark.jars", jars_csv)
    else:
        builder = builder.config("spark.jars.packages", settings.spark_jar_packages)
    return builder.getOrCreate()


def plain(counts: dict) -> dict:
    return {k: (float(v) if isinstance(v, float) else int(v)) for k, v in counts.items()}


def main() -> dict:
    from src.common.settings import get_settings
    from src.ingestion.ingest_webhooks import ensure_dlq_table, ensure_webhook_table
    from src.processing.reconcile import run_reconciliation

    settings = get_settings()
    table = settings.webhook_table
    spark = build_spark(settings)
    spark.sparkContext.setLogLevel("WARN")
    sta_lines = subset_rows = None
    try:
        ensure_webhook_table(spark, table)
        ensure_dlq_table(spark, settings.dlq_table)
        # The warehouse persists between runs; a failed earlier run leaves rows
        # behind and run A's counts would include them.
        spark.sql(f"DELETE FROM {table}")  # noqa: S608 -- table from settings
        write_curated()

        if os.path.exists(STA_PATH):
            os.unlink(STA_PATH)
        seed_hooks(spark, table)
        counts_a = plain(run_reconciliation(BATCH_DATE))
        assert counts_a.get("bank_statement") == 0, counts_a

        spark.sql(f"DELETE FROM {table}")  # noqa: S608 -- table from settings
        seed_hooks(spark, table)
        sta_lines, subset_rows = write_statement_subset()
        counts_b = plain(run_reconciliation(BATCH_DATE))

        matched_a = counts_a.get("batch_MATCHED", 0)
        matched_b = counts_b.get("batch_MATCHED", 0)
        bank_missing = counts_b.get("bank_missing", 0)
        assert counts_b.get("bank_statement") == 1, counts_b
        assert matched_b + bank_missing == matched_a, (counts_a, counts_b)
        assert counts_b.get("batch_EXCEPTION_MISSING_BANK_STATEMENT", 0) == bank_missing
        assert counts_b.get("batch_EXCEPTION_FEE_MISMATCH") == counts_a.get(
            "batch_EXCEPTION_FEE_MISMATCH"
        )
        assert counts_b.get("settlement_rows_deduped") == counts_a.get("settlement_rows_deduped")
        assert counts_b.get("bank_orphans") == 0, counts_b

        result = {
            "batch_date": BATCH_DATE,
            "sample_limit": LIMIT,
            "statement_lines": sta_lines,
            "statement_subset_rows": subset_rows,
            "run_a_no_bank": counts_a,
            "run_b_with_bank": counts_b,
            "demoted": bank_missing,
        }
        os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
        with open(OUT_PATH, "w", encoding="utf-8") as fh:
            json.dump(result, fh, indent=2, sort_keys=True)
        print(json.dumps(result, indent=2, sort_keys=True))
        return result
    finally:
        for path in (CURATED, STA_PATH):
            if os.path.exists(path):
                os.unlink(path)
        spark.stop()


if __name__ == "__main__":
    main()
