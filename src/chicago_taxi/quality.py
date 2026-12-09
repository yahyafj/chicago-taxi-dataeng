"""Persisted blocking quality gates for the Bronze and Silver layers."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from chicago_taxi.config import MAX_REJECT_RATE, STATE_ROOT
from chicago_taxi.spark_jobs import _partition, _spark, invalid_condition
from chicago_taxi.storage import get_json, list_objects, object_exists

REQUIRED_BRONZE_COLUMNS = {"trip_id", "trip_start_timestamp"}


def _report_path(layer: str, start_date: str, end_date: str):
    return (
        STATE_ROOT
        / "quality_reports"
        / layer
        / f"start_date={start_date}_end_date={end_date}"
        / "report.json"
    )


def _write_report(report: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    staged = path.with_suffix(".json.tmp")
    staged.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    os.replace(staged, path)


def _finish_gate(report: dict, path: Path) -> dict:
    failed = [check for check in report["checks"] if not check["passed"]]
    report["status"] = "FAIL" if failed else "PASS"
    report["failed_checks"] = [check["name"] for check in failed]
    report["warnings"] = report.get("warnings", [])
    _write_report(report, path)
    if failed:
        raise RuntimeError(
            f"{report['layer'].title()} quality gate failed: "
            + ", ".join(report["failed_checks"])
        )
    return report


def evaluate_bronze(
    *, start_date: str, end_date: str, manifest: dict, raw_page_count: int,
    row_count: int, columns: set, null_key_rows: int, duplicate_ids: int,
) -> dict:
    """Pure Bronze rule evaluation, kept separate from Spark I/O for tests."""
    missing = sorted(REQUIRED_BRONZE_COLUMNS - set(columns))
    manifest_rows = int(manifest.get("rows_downloaded", -1))
    manifest_pages = int(manifest.get("pages_downloaded", -1))
    checks = [
        {"name": "source_window_matches_run", "passed": (
            manifest.get("start_date_inclusive") == start_date
            and manifest.get("end_date_exclusive") == end_date
        )},
        {"name": "raw_pages_present", "passed": raw_page_count > 0},
        {"name": "page_count_matches_manifest", "passed": raw_page_count == manifest_pages},
        {"name": "required_columns_present", "passed": not missing, "missing": missing},
        {"name": "bronze_non_empty", "passed": row_count > 0, "rows": row_count},
        {"name": "manifest_count_matches_parquet", "passed": row_count == manifest_rows,
         "manifest_rows": manifest_rows, "parquet_rows": row_count},
        {"name": "required_keys_non_null", "passed": null_key_rows == 0,
         "null_key_rows": null_key_rows},
    ]
    warnings = []
    if not manifest.get("window_fully_paginated", False):
        warnings.append(
            "Configured row cap reached; this intentionally bounded sample is not the full date window."
        )
    if duplicate_ids:
        warnings.append(f"{duplicate_ids} duplicate trip_id rows are left for Silver deduplication.")
    return {
        "layer": "bronze",
        "window": {"start_date": start_date, "end_date_exclusive": end_date},
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "rows": row_count,
        "columns": len(columns),
        "raw_pages": raw_page_count,
        "duplicate_trip_ids": duplicate_ids,
        "window_fully_paginated": bool(manifest.get("window_fully_paginated", False)),
        "checks": checks,
        "warnings": warnings,
    }


def evaluate_silver(
    *, start_date: str, end_date: str, input_rows: int, valid_rows: int,
    rejected_rows: int, duplicate_ids: int, invalid_survivors: int,
    max_reject_rate: float = MAX_REJECT_RATE,
) -> dict:
    """Pure Silver reconciliation, rejection-rate, validity and uniqueness rules."""
    duplicates_removed = input_rows - valid_rows - rejected_rows
    reject_rate = rejected_rows / input_rows if input_rows else 1.0
    reconciled = input_rows == valid_rows + rejected_rows + duplicates_removed
    checks = [
        {"name": "silver_non_empty", "passed": valid_rows > 0, "valid_rows": valid_rows},
        {"name": "input_reconciles_to_silver_quarantine_and_dedup",
         "passed": reconciled and duplicates_removed >= 0,
         "input_rows": input_rows, "valid_rows": valid_rows,
         "rejected_rows": rejected_rows, "duplicates_removed": duplicates_removed},
        {"name": "rejection_rate_below_threshold", "passed": reject_rate <= max_reject_rate,
         "reject_rate": round(reject_rate, 6), "max_reject_rate": max_reject_rate},
        {"name": "valid_trip_ids_unique", "passed": duplicate_ids == 0,
         "duplicate_trip_ids": duplicate_ids},
        {"name": "no_invalid_rows_survive_in_silver", "passed": invalid_survivors == 0,
         "invalid_survivors": invalid_survivors},
    ]
    return {
        "layer": "silver",
        "window": {"start_date": start_date, "end_date_exclusive": end_date},
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "input_rows": input_rows,
        "valid_rows": valid_rows,
        "rejected_rows": rejected_rows,
        "duplicates_removed": duplicates_removed,
        "reject_rate": round(reject_rate, 6),
        "max_reject_rate": max_reject_rate,
        "checks": checks,
    }


def validate_bronze(start_date: str, end_date: str) -> dict:
    """Check Bronze files, schema, materialized counts, and source manifest."""
    spark = _spark()
    try:
        root = _partition("bronze", start_date, end_date)
        manifest_uri = f"{root}/manifest.json"
        if not object_exists(manifest_uri):
            report = {
                "layer": "bronze",
                "window": {"start_date": start_date, "end_date_exclusive": end_date},
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "checks": [{"name": "manifest_exists", "passed": False}],
            }
            return _finish_gate(report, _report_path("bronze", start_date, end_date))

        manifest = get_json(manifest_uri)
        raw_pages = [key for key in list_objects(f"{root}/raw_pages/") if key.endswith(".json")]
        bronze = spark.read.parquet(f"{root}/records")
        row_count = bronze.count()
        columns = set(bronze.columns)
        null_key_rows = bronze.filter(
            "trip_id IS NULL OR trip_start_timestamp IS NULL"
        ).count()
        duplicate_ids = row_count - bronze.select("trip_id").distinct().count()
        report = evaluate_bronze(
            start_date=start_date, end_date=end_date, manifest=manifest,
            raw_page_count=len(raw_pages), row_count=row_count, columns=columns,
            null_key_rows=null_key_rows, duplicate_ids=duplicate_ids,
        )
        return _finish_gate(report, _report_path("bronze", start_date, end_date))
    finally:
        spark.stop()


def validate_silver(start_date: str, end_date: str) -> dict:
    """Reconcile Silver and quarantine, enforce reject threshold and uniqueness."""
    spark = _spark()
    try:
        bronze = spark.read.parquet(f"{_partition('bronze', start_date, end_date)}/records")
        silver = spark.read.parquet(_partition("silver", start_date, end_date))
        rejected = spark.read.parquet(_partition("quarantine", start_date, end_date))
        input_rows = bronze.count()
        valid_rows = silver.count()
        rejected_rows = rejected.count()
        duplicate_ids = valid_rows - silver.select("trip_id").distinct().count()
        invalid_survivors = silver.filter(invalid_condition(silver)).count()
        report = evaluate_silver(
            start_date=start_date, end_date=end_date, input_rows=input_rows,
            valid_rows=valid_rows, rejected_rows=rejected_rows,
            duplicate_ids=duplicate_ids, invalid_survivors=invalid_survivors,
        )
        return _finish_gate(report, _report_path("silver", start_date, end_date))
    finally:
        spark.stop()
