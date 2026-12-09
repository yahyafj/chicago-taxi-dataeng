"""Gold business aggregations over approved Silver data."""

import uuid

from chicago_taxi.spark_jobs import _partition, _spark
from chicago_taxi.storage import publish_prefix


def run_gold(start_date: str, end_date: str) -> dict:
    """Aggregate approved Silver trips into daily KPIs and pickup-area counts."""
    from pyspark.sql import functions as F

    spark = _spark()
    try:
        silver_uri = _partition("silver", start_date, end_date)
        silver = spark.read.parquet(silver_uri)
        daily = silver.groupBy("trip_date").agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("trip_total"), 2).alias("revenue_total"),
            F.round(F.avg("trip_seconds") / 60.0, 2).alias("average_duration_minutes"),
        )
        pickups = (
            silver.filter(F.col("pickup_community_area").isNotNull())
            .groupBy("pickup_community_area")
            .agg(F.count("*").alias("trip_count"))
            .orderBy(F.desc("trip_count"), F.asc("pickup_community_area"))
        )

        target = _partition("gold", start_date, end_date)
        staged = f"{target}.staging-{uuid.uuid4().hex}"
        daily.write.mode("overwrite").parquet(f"{staged}/daily_metrics")
        pickups.write.mode("overwrite").parquet(f"{staged}/top_pickup_areas")
        publish_prefix(staged, target)
        return {"gold_daily_rows": daily.count(), "gold_pickup_areas": pickups.count()}
    finally:
        spark.stop()
