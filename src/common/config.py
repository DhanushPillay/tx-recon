import os

from pyspark.sql import SparkSession

from src.common.settings import get_settings


def _check_java_home() -> None:
    import logging
    import shutil

    java_home = os.environ.get("JAVA_HOME")
    if not java_home:
        return
    exe = os.path.join(java_home, "bin", "java.exe" if os.name == "nt" else "java")
    if not os.path.isfile(exe):
        logging.getLogger(__name__).warning(
            "Ignoring dangling JAVA_HOME=%s (no java binary at %s), falling back to PATH=%s",
            java_home,
            exe,
            shutil.which("java"),
        )
        os.environ.pop("JAVA_HOME", None)


def get_spark_session(app_name: str = "TxRecon") -> SparkSession:
    settings = get_settings()

    if settings.iceberg_warehouse.startswith("s3a://") and (
        not settings.minio_access_key or not settings.minio_secret_key
    ):
        raise RuntimeError(
            "MINIO_ACCESS_KEY/MINIO_SECRET_KEY must be set for s3a warehouse "
            "(see .env.example); refusing to start with empty creds."
        )

    os.environ.pop("SPARK_HOME", None)
    _check_java_home()

    packages = settings.spark_jar_packages.split(",")

    spark = (
        SparkSession.builder.appName(app_name)
        .master(settings.spark_master)
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.executor.memory", settings.spark_executor_memory)
        .config(
            "spark.driver.extraJavaOptions",
            "-XX:TieredStopAtLevel=1" if os.environ.get("SPARK_TIERED_STOP") == "1" else "",
        )
        .config(
            "spark.executor.extraJavaOptions",
            "-XX:TieredStopAtLevel=1" if os.environ.get("SPARK_TIERED_STOP") == "1" else "",
        )
        .config("spark.executor.cores", str(settings.spark_executor_cores))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions",
        )
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config(
            "spark.sql.catalog.nessie.uri",
            f"http://{settings.nessie_host}:{settings.nessie_port}/api/{settings.nessie_api_version}",
        )
        .config("spark.sql.catalog.nessie.ref", settings.nessie_ref)
        .config("spark.sql.catalog.nessie.authentication.type", "NONE")
        .config(
            "spark.sql.catalog.nessie.catalog-impl",
            "org.apache.iceberg.nessie.NessieCatalog",
        )
        .config(
            "spark.sql.catalog.nessie.warehouse",
            settings.iceberg_warehouse.replace("s3a://", "s3://"),
        )
        .config(
            "spark.sql.catalog.nessie.io-impl",
            "org.apache.iceberg.hadoop.HadoopFileIO"
            if settings.iceberg_warehouse.startswith("file:")
            else "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config("spark.sql.catalog.nessie.s3.endpoint", settings.minio_endpoint)
        .config("spark.sql.catalog.nessie.s3.path-style-access", "true")
        .config("spark.sql.catalog.nessie.s3.region", "us-east-1")
        .config("spark.sql.catalog.nessie.s3.access-key-id", settings.minio_access_key)
        .config("spark.sql.catalog.nessie.s3.secret-access-key", settings.minio_secret_key)
        .config("spark.sql.catalog.nessie.client.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.endpoint", settings.minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", settings.minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.shuffle.partitions", str(settings.spark_shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64MB")
        .config("spark.sql.adaptive.coalescePartitions.initialPartitionNum", "32")
        .config("spark.sql.adaptive.optimizeSkewsInReorderedPartitions.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", "10485760")
        .config("spark.default.parallelism", str(settings.spark_shuffle_partitions))
        .config("spark.hadoop.fs.s3a.committer.name", "directory")
        .config("spark.sql.streaming.checkpoint.compress", "true")
        # A host-level HADOOP_CONF_DIR can point fs.defaultFS at an HDFS that
        # is not running (or at MinIO on :9000). Staging CSVs live on local
        # disk and lakehouse paths are always explicit s3a://, so pin it.
        .config("spark.hadoop.fs.defaultFS", "file:///")
    )

    return spark.getOrCreate()
