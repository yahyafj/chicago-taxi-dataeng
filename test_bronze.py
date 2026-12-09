import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from chicago_taxi import bronze


class BronzeTests(unittest.TestCase):
    def test_window_is_half_open_and_validated(self):
        bronze._validate_window("2023-06-01", "2023-06-02")
        with self.assertRaises(ValueError):
            bronze._validate_window("2023-06-02", "2023-06-01")
        with self.assertRaises(ValueError):
            bronze._validate_window("2023-06-01", "not-a-date")

    def test_extract_paginates_preserves_source_json_and_replaces_partition(self):
        payloads = [
            b'[{"trip_id":"a","trip_start_timestamp":"2023-06-01T00:00:00.000"}]',
            b'[{"trip_id":"b","trip_start_timestamp":"2023-06-01T00:15:00.000"}]',
            b'[]',
        ]
        uploads = {}
        published = []

        def capture_upload(local_path, uri, content_type):
            uploads[uri] = {"body": local_path.read_bytes(), "content_type": content_type}

        with tempfile.TemporaryDirectory() as temp:
            with patch.object(bronze, "LAKE_URI", "s3a://test-lake"), patch.object(
                bronze, "PAGE_SIZE", 1
            ), patch.object(bronze, "MAX_ROWS", 10), patch.object(
                bronze, "fetch_page", side_effect=payloads
            ) as fetch, patch.object(bronze, "upload_file", side_effect=capture_upload), patch.object(
                bronze, "publish_prefix", side_effect=lambda source, target: published.append((source, target))
            ):
                partition = bronze.extract_to_bronze("2023-06-01", "2023-06-02")
                self.assertEqual(partition, "s3a://test-lake/bronze/start_date=2023-06-01_end_date=2023-06-02")
                manifest_uri = next(uri for uri in uploads if uri.endswith("/manifest.json"))
                manifest = json.loads(uploads[manifest_uri]["body"])
                self.assertEqual(manifest["rows_downloaded"], 2)
                self.assertTrue(manifest["window_fully_paginated"])
                self.assertEqual(fetch.call_count, 3)
                page_uri = next(uri for uri in uploads if uri.endswith("/page-00000.json"))
                self.assertEqual(uploads[page_uri]["body"], payloads[0])
                self.assertEqual(uploads[page_uri]["content_type"], "application/json")
                self.assertEqual(published[0][1], partition)

                # A second run publishes a clean replacement prefix, not an append.
                uploads.clear()
                fetch.side_effect = [b'[{"trip_id":"c"}]', b'[]']
                bronze.extract_to_bronze("2023-06-01", "2023-06-02")
                page_uris = [uri for uri in uploads if "/raw_pages/" in uri]
                self.assertEqual(len(page_uris), 1)
                self.assertTrue(page_uris[0].endswith("/page-00000.json"))
                self.assertEqual(json.loads(uploads[page_uris[0]]["body"])[0]["trip_id"], "c")
                self.assertEqual(len(published), 2)


if __name__ == "__main__":
    unittest.main()
