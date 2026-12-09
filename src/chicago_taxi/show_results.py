"""Print the default Gold partition from the S3-compatible lake."""

from chicago_taxi.config import DEFAULT_END, DEFAULT_START
from chicago_taxi.spark_jobs import _partition, _spark
from chicago_taxi.storage import list_objects


def main() -> None:
    partition = _partition("gold", DEFAULT_START, DEFAULT_END)
    daily_path = f"{partition}/daily_metrics"
    pickup_path = f"{partition}/top_pickup_areas"
    if not list_objects(daily_path) or not list_objects(pickup_path):
        raise SystemExit(
            f"Gold outputs are missing for {DEFAULT_START} to {DEFAULT_END}. "
            "Run and approve the chicago_taxi_pipeline DAG first."
        )

    spark = _spark()
    try:
        print("Gold: daily metrics")
        spark.read.parquet(daily_path).orderBy("trip_date").show(100, truncate=False)
        print("Gold: most frequent pickup areas")
        (
            spark.read.parquet(pickup_path)
            .orderBy("trip_count", ascending=False)
            .show(10, truncate=False)
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
