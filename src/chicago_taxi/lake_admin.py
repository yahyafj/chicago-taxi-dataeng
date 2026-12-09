"""Initialize and inspect the local S3-compatible data lake."""

import argparse

from chicago_taxi.config import LAKE_BUCKET, LAKE_URI
from chicago_taxi.storage import ensure_bucket, list_objects


def check_window(start_date: str, end_date: str) -> bool:
    checks = {
        "Bronze raw pages": list_objects(
            f"{LAKE_URI}/bronze/start_date={start_date}_end_date={end_date}/raw_pages/"
        ),
        "Bronze Parquet": list_objects(
            f"{LAKE_URI}/bronze/start_date={start_date}_end_date={end_date}/records/"
        ),
        "Silver Parquet": list_objects(
            f"{LAKE_URI}/silver/start_date={start_date}_end_date={end_date}/"
        ),
        "Quarantine Parquet": list_objects(
            f"{LAKE_URI}/quarantine/start_date={start_date}_end_date={end_date}/"
        ),
        "Gold daily metrics": list_objects(
            f"{LAKE_URI}/gold/start_date={start_date}_end_date={end_date}/daily_metrics/"
        ),
        "Gold pickup areas": list_objects(
            f"{LAKE_URI}/gold/start_date={start_date}_end_date={end_date}/top_pickup_areas/"
        ),
    }
    for name, keys in checks.items():
        print(f"{'OK' if keys else 'MISSING'}  {name}: {len(keys)} object(s)")
    return all(checks.values())


def main() -> None:
    parser = argparse.ArgumentParser(description="Manage the local MinIO lake")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("init", help="create the configured lake bucket if missing")
    check = subparsers.add_parser("check", help="check all medallion outputs for one window")
    check.add_argument("--start-date", required=True)
    check.add_argument("--end-date", required=True, help="exclusive end date")
    args = parser.parse_args()

    if args.command == "init":
        ensure_bucket()
        print(f"S3 bucket ready: {LAKE_BUCKET}")
    elif not check_window(args.start_date, args.end_date):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
