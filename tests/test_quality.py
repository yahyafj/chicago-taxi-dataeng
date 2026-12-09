import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from chicago_taxi import approval
from chicago_taxi.quality import evaluate_bronze, evaluate_silver


class QualityGateTests(unittest.TestCase):
    def test_bronze_accepts_the_documented_bounded_sample_with_warning(self):
        report = evaluate_bronze(
            start_date="2023-06-01",
            end_date="2023-06-02",
            manifest={
                "start_date_inclusive": "2023-06-01",
                "end_date_exclusive": "2023-06-02",
                "rows_downloaded": 100,
                "pages_downloaded": 2,
                "window_fully_paginated": False,
            },
            raw_page_count=2,
            row_count=100,
            columns={"trip_id", "trip_start_timestamp"},
            null_key_rows=0,
            duplicate_ids=0,
        )
        self.assertTrue(all(check["passed"] for check in report["checks"]))
        self.assertFalse(report["window_fully_paginated"])
        self.assertTrue(report["warnings"])

    def test_bronze_blocks_manifest_mismatch_and_missing_required_column(self):
        report = evaluate_bronze(
            start_date="2023-06-01",
            end_date="2023-06-02",
            manifest={"start_date_inclusive": "2023-06-01", "end_date_exclusive": "2023-06-02",
                      "rows_downloaded": 101, "pages_downloaded": 1},
            raw_page_count=1,
            row_count=100,
            columns={"trip_id"},
            null_key_rows=0,
            duplicate_ids=0,
        )
        failed = {check["name"] for check in report["checks"] if not check["passed"]}
        self.assertIn("required_columns_present", failed)
        self.assertIn("manifest_count_matches_parquet", failed)

    def test_silver_reconciles_accepted_and_rejected_rows(self):
        report = evaluate_silver(
            start_date="2023-06-01", end_date="2023-06-02", input_rows=10000,
            valid_rows=9812, rejected_rows=188, duplicate_ids=0, invalid_survivors=0,
        )
        self.assertTrue(all(check["passed"] for check in report["checks"]))
        self.assertEqual(report["reject_rate"], 0.0188)

    def test_silver_blocks_high_rejection_rate_and_invalid_survivors(self):
        report = evaluate_silver(
            start_date="2023-06-01", end_date="2023-06-02", input_rows=100,
            valid_rows=90, rejected_rows=10, duplicate_ids=1, invalid_survivors=2,
            max_reject_rate=0.05,
        )
        failed = {check["name"] for check in report["checks"] if not check["passed"]}
        self.assertIn("rejection_rate_below_threshold", failed)
        self.assertIn("valid_trip_ids_unique", failed)
        self.assertIn("no_invalid_rows_survive_in_silver", failed)


class HumanApprovalTests(unittest.TestCase):
    def test_decision_routes_to_gold_or_explicit_stop_task(self):
        self.assertEqual(approval.task_for_decision("approve"), "build_gold_metrics")
        self.assertEqual(approval.task_for_decision("reject"), "stop_after_rejection")
        with self.assertRaises(ValueError):
            approval.task_for_decision("maybe")

    def test_decision_file_is_bound_to_one_run_and_not_overwritten(self):
        with tempfile.TemporaryDirectory() as temp:
            with patch.object(approval, "STATE_ROOT", Path(temp)):
                path = approval.write_decision("approve", "manual__2026-06-01T12:00:00+00:00", "Reviewed")
                payload = json.loads(path.read_text())
                self.assertEqual(payload["decision"], "approve")
                self.assertEqual(payload["reason"], "Reviewed")
                with self.assertRaises(FileExistsError):
                    approval.write_decision("reject", "manual__2026-06-01T12:00:00+00:00")


if __name__ == "__main__":
    unittest.main()
