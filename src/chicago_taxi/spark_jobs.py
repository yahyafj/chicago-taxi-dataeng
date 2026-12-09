"""Shared Spark setup, Bronze materialization, and quality predicates."""

import json
import tempfile
import uuid
from pathlib import Path

from chicago_taxi.config import (
    LAKE_BUCKET,
    LAKE_URI,
    S3_ACCESS_KEY,
    S3_ENDPOINT_URL,
    S3_SECRET_KEY,
)
from chicago_taxi.storage import download_prefix, publish_prefix


def _spark():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName("chicago-taxi-medallion")
        .master("local[*]")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT_URL)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .getOrCreate()
    )


def _partition(layer: str, start_date: str, end_date: str) -> str:
    return f"{LAKE_URI}/{layer}/start_date={start_date}_end_date={end_date}"


def invalid_condition(df):
    """Shared Silver validity predicate used by transformation and its gate."""
    from pyspark.sql import functions as F

    return (
        F.col("trip_id").isNull()
        | F.col("trip_start_timestamp").isNull()
        | F.col("trip_end_timestamp").isNull()
        | F.col("trip_seconds").isNull()
        | (F.col("trip_seconds") <= 0)
        | F.col("trip_total").isNull()
        | (F.col("trip_total") < 0)
    )


def invalid_reason_expression():
    """Describe the first blocking Silver rule for rejected rows."""
    from pyspark.sql import functions as F

    return (
        F.when(F.col("trip_id").isNull(), "missing_trip_id")
        .when(F.col("trip_start_timestamp").isNull(), "invalid_trip_start_timestamp")
        .when(F.col("trip_end_timestamp").isNull(), "invalid_trip_end_timestamp")
        .when(F.col("trip_seconds").isNull(), "missing_trip_seconds")
        .when(F.col("trip_seconds") <= 0, "non_positive_trip_seconds")
        .when(F.col("trip_total").isNull(), "missing_trip_total")
        .when(F.col("trip_total") < 0, "negative_trip_total")
    )


def _write_parquet(df, target_uri: str) -> None:
    staged_uri = f"{target_uri}.staging-{uuid.uuid4().hex}"
    df.write.mode("overwrite").parquet(staged_uri)
    publish_prefix(staged_uri, target_uri)


def materialize_bronze(start_date: str, end_date: str) -> dict:
    """Parse preserved SODA JSON objects and write Bronze Parquet to the lake."""
    spark = _spark()
    try:
        root = _partition("bronze", start_date, end_date)
        with tempfile.TemporaryDirectory(prefix="chicago-taxi-bronze-") as temp_dir:
            raw_dir = Path(temp_dir) / "raw_pages"
            object_count = download_prefix(f"{root}/raw_pages/", raw_dir)
            pages = sorted(raw_dir.glob("page-*.json"))
            if object_count == 0 or not pages:
                raise RuntimeError(f"No raw SODA pages found under {root}/raw_pages/")

            # Keep each original JSON array untouched in MinIO. Spark reads a
            # temporary newline-delimited view because its JSON reader expects
            # one object per line unless multiline mode is enabled.
            line_file = Path(temp_dir) / "records.jsonl"
            with line_file.open("w") as output:
                for page in pages:
                    records = json.loads(page.read_text())
                    if not isinstance(records, list):
                        raise RuntimeError(f"Expected a JSON array in source page {page.name}")
                    for record in records:
                        output.write(json.dumps(record, separators=(",", ":")) + "\n")
            raw = spark.read.json(str(line_file))
            missing = {"trip_id", "trip_start_timestamp"} - set(raw.columns)
            if missing:
                raise RuntimeError(f"Source schema is missing required columns: {sorted(missing)}")
            rows = raw.count()
            _write_parquet(raw, f"{root}/records")
        return {"bronze_rows": rows, "bronze_columns": len(raw.columns)}
    finally:
        spark.stop()
