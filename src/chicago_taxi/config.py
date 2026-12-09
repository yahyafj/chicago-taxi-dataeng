"""Small environment-driven configuration shared by the pipeline stages."""

import os
from pathlib import Path


LAKE_BUCKET = os.getenv("LAKE_BUCKET", "chicago-taxi-lake")
LAKE_URI = f"s3a://{LAKE_BUCKET}"
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://rustfs:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "chicagotaxi")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "chicago-taxi-local-secret")
STATE_ROOT = Path(os.getenv("STATE_ROOT", "/opt/airflow/state"))
SODA_ENDPOINT = os.getenv(
    "SODA_ENDPOINT", "https://data.cityofchicago.org/resource/wrvz-psew.json"
)
DEFAULT_START = os.getenv("START_DATE", "2023-06-01")
DEFAULT_END = os.getenv("END_DATE", "2023-06-02")  # exclusive
PAGE_SIZE = int(os.getenv("PAGE_SIZE", "5000"))
MAX_ROWS = int(os.getenv("MAX_ROWS", "10000"))
HTTP_TIMEOUT_SECONDS = int(os.getenv("HTTP_TIMEOUT_SECONDS", "30"))
MAX_REJECT_RATE = float(os.getenv("MAX_REJECT_RATE", "0.05"))
