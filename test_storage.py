import unittest
from unittest.mock import Mock, call, patch

from chicago_taxi import storage


class S3LakeTests(unittest.TestCase):
    def test_bucket_key_parses_s3a_uri_and_rejects_local_paths(self):
        self.assertEqual(storage._bucket_key("s3a://taxi-lake/bronze/file.json"), ("taxi-lake", "bronze/file.json"))
        with self.assertRaises(ValueError):
            storage._bucket_key("/tmp/file.json")

    def test_publish_prefix_replaces_objects_from_staging(self):
        client = Mock()
        staged_keys = [
            "lake/silver/window.staging-run/part-000.parquet",
            "lake/silver/window.staging-run/_SUCCESS",
        ]
        with patch.object(storage, "list_objects", return_value=staged_keys) as list_objects, patch.object(
            storage, "delete_prefix"
        ) as delete_prefix, patch.object(storage, "s3_client", return_value=client):
            storage.publish_prefix(
                "s3a://taxi-lake/lake/silver/window.staging-run",
                "s3a://taxi-lake/lake/silver/window",
            )
        delete_prefix.assert_has_calls(
            [call("s3a://taxi-lake/lake/silver/window/"),
             call("s3a://taxi-lake/lake/silver/window.staging-run/")]
        )
        list_objects.assert_called_once_with("s3a://taxi-lake/lake/silver/window.staging-run/")
        self.assertEqual(client.copy_object.call_count, 2)
        client.copy_object.assert_has_calls([
            call(Bucket="taxi-lake", Key="lake/silver/window/part-000.parquet",
                 CopySource={"Bucket": "taxi-lake", "Key": staged_keys[0]}),
            call(Bucket="taxi-lake", Key="lake/silver/window/_SUCCESS",
                 CopySource={"Bucket": "taxi-lake", "Key": staged_keys[1]}),
        ])


if __name__ == "__main__":
    unittest.main()
