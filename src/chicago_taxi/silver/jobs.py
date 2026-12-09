"""Silver normalization, validation, deduplication and quarantine."""

from chicago_taxi.spark_jobs import (
    _partition,
    _spark,
    _write_parquet,
    invalid_condition,
    invalid_reason_expression,
)


def run_silver(start_date: str, end_date: str) -> dict:
    """Read Bronze from S3, normalize trips, and publish Silver/quarantine."""
    from pyspark.sql import functions as F

    spark = _spark()
    try:
        bronze_uri = f"{_partition('bronze', start_date, end_date)}/records"
        df = spark.read.parquet(bronze_uri)
        required = {
            "trip_id", "trip_start_timestamp", "trip_end_timestamp", "trip_seconds",
            "trip_total", "pickup_community_area",
        }
        missing = required - set(df.columns)
        if missing:
            raise RuntimeError(f"Source schema is missing required columns: {sorted(missing)}")

        typed = df.withColumn("trip_id", F.col("trip_id").cast("string"))
        for name in ("trip_start_timestamp", "trip_end_timestamp"):
            typed = typed.withColumn(name, F.to_timestamp(name))
        for name in ("trip_seconds", "pickup_community_area", "dropoff_community_area"):
            if name in typed.columns:
                typed = typed.withColumn(name, F.col(name).cast("long"))
        for name in (
            "trip_miles", "fare", "tips", "tolls", "extras", "trip_total",
            "pickup_centroid_latitude", "pickup_centroid_longitude",
            "dropoff_centroid_latitude", "dropoff_centroid_longitude",
        ):
            if name in typed.columns:
                typed = typed.withColumn(name, F.col(name).cast("double"))
        typed = typed.withColumn("trip_date", F.to_date("trip_start_timestamp"))

        rejected = typed.filter(invalid_condition(typed)).withColumn(
            "reject_reason", invalid_reason_expression()
        )
        valid = typed.filter(~invalid_condition(typed)).dropDuplicates(["trip_id"])
        input_rows = typed.count()
        rejected_rows = rejected.count()
        valid_rows = valid.count()
        duplicates_removed = input_rows - rejected_rows - valid_rows
        if valid_rows == 0:
            raise RuntimeError("Silver quality gate failed: no valid rows")

        _write_parquet(valid, _partition("silver", start_date, end_date))
        _write_parquet(rejected, _partition("quarantine", start_date, end_date))
        return {
            "input_rows": input_rows,
            "valid_rows": valid_rows,
            "rejected_rows": rejected_rows,
            "duplicates_removed": duplicates_removed,
        }
    finally:
        spark.stop()
