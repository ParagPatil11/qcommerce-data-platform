"""SparkSession factory: local mode, Delta Lake, MinIO over s3a.

Jar versions are derived, not hard-coded:
* Delta: `configure_spark_with_delta_pip` picks the jar matching the installed delta-spark.
* hadoop-aws: must match the Hadoop client jars bundled with PySpark, so we read
  that version from PySpark's own jars folder.
Jars download once from Maven into an Ivy cache kept on a Docker volume.
"""

from __future__ import annotations

import glob
import os
import re

from pyspark.sql import SparkSession

from common.settings import Settings, get_settings


def bundled_hadoop_version() -> str:
    import pyspark

    jars = glob.glob(os.path.join(os.path.dirname(pyspark.__file__), "jars", "hadoop-client-api-*.jar"))
    if not jars:
        raise RuntimeError("Could not find hadoop-client-api jar inside PySpark")
    return re.search(r"hadoop-client-api-(.+)\.jar$", jars[0]).group(1)


def _base_builder(app_name: str) -> SparkSession.Builder:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", os.getenv("QC_SPARK_DRIVER_MEMORY", "1200m"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")      # all timestamps normalised to UTC
        # store timestamps as UTC-adjusted INT64 (not legacy INT96) so DuckDB reads them as TIMESTAMPTZ
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
    )


def build_spark(app_name: str, settings: Settings | None = None) -> SparkSession:
    """Full session used by the pipeline (Delta + s3a)."""
    from delta import configure_spark_with_delta_pip

    s = settings or get_settings()
    builder = (
        _base_builder(app_name)
        .config("spark.jars.ivy", os.getenv("QC_IVY_DIR", "/opt/airflow/ivy"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.hadoop.fs.s3a.endpoint", s.s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", s.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", s.s3_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(s.s3_endpoint.startswith("https")).lower())
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    )
    extra = [f"org.apache.hadoop:hadoop-aws:{bundled_hadoop_version()}"]
    return configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()


def build_local_spark(app_name: str = "qc-tests") -> SparkSession:
    """Plain local session for unit tests: no Delta, no S3, no downloads."""
    return _base_builder(app_name).config("spark.driver.memory", "1g").getOrCreate()


def lake_uri(bucket: str, path: str, settings: Settings | None = None) -> str:
    s = settings or get_settings()
    if s.storage_mode == "local":
        return os.path.abspath(os.path.join(s.local_root, bucket, path))
    return f"s3a://{bucket}/{path}"
