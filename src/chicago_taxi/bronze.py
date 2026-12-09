"""Paginated SODA extraction and immutable-as-received Bronze JSON pages."""

import json
import tempfile
import time
import uuid
from datetime import date
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from chicago_taxi.config import (
    DEFAULT_END,
    DEFAULT_START,
    HTTP_TIMEOUT_SECONDS,
    MAX_ROWS,
    PAGE_SIZE,
    SODA_ENDPOINT,
)
from chicago_taxi.config import LAKE_URI
from chicago_taxi.storage import delete_prefix, publish_prefix, upload_file


def _validate_window(start_date: str, end_date: str) -> None:
    start, end = date.fromisoformat(start_date), date.fromisoformat(end_date)
    if start >= end:
        raise ValueError("start_date must be earlier than the exclusive end_date")


def fetch_page(start_date: str, end_date: str, offset: int, limit: int) -> bytes:
    """Fetch one ordered JSON page; URL-encode SODA parameters safely."""
    where = (
        f"trip_start_timestamp >= '{start_date}T00:00:00' AND "
        f"trip_start_timestamp < '{end_date}T00:00:00'"
    )
    params = {
        "$where": where,
        "$order": "trip_start_timestamp ASC, trip_id ASC",
        "$limit": str(limit),
        "$offset": str(offset),
    }
    request = Request(
        SODA_ENDPOINT + "?" + urlencode(params),
        headers={"User-Agent": "chicago-taxi-local-pipeline/1.0", "Accept": "application/json"},
    )
    for attempt in range(3):
        try:
            with urlopen(request, timeout=HTTP_TIMEOUT_SECONDS) as response:
                return response.read()
        except HTTPError as exc:
            if exc.code < 500 and exc.code != 429:
                raise RuntimeError(f"SODA request failed with HTTP {exc.code}") from exc
            if attempt == 2:
                raise
        except (URLError, TimeoutError):
            if attempt == 2:
                raise
        time.sleep(2**attempt)
    raise RuntimeError("SODA request failed after retries")


def extract_to_bronze(start_date: str = DEFAULT_START, end_date: str = DEFAULT_END) -> str:
    """Download a bounded half-open window and publish raw pages to S3 Bronze."""
    _validate_window(start_date, end_date)
    if PAGE_SIZE <= 0 or MAX_ROWS <= 0:
        raise ValueError("PAGE_SIZE and MAX_ROWS must be positive")

    partition = f"{LAKE_URI}/bronze/start_date={start_date}_end_date={end_date}"
    staged_uri = f"{partition}.staging-{uuid.uuid4().hex}"
    with tempfile.TemporaryDirectory(prefix="chicago-taxi-extract-") as temporary:
        staged = Path(temporary)
        raw_dir = staged / "raw_pages"
        raw_dir.mkdir(parents=True)
        count = 0
        pages = 0
        complete = True
        while count < MAX_ROWS:
            limit = min(PAGE_SIZE, MAX_ROWS - count)
            payload = fetch_page(start_date, end_date, count, limit)
            try:
                records = json.loads(payload)
            except json.JSONDecodeError as exc:
                raise RuntimeError("SODA returned invalid JSON") from exc
            if not isinstance(records, list):
                raise RuntimeError("SODA response must be a JSON array")
            if not records:
                break
            (raw_dir / f"page-{pages:05d}.json").write_bytes(payload)
            pages += 1
            count += len(records)
            if len(records) < limit:
                break
            if count == MAX_ROWS:
                complete = False
                break
        if count == 0:
            raise RuntimeError("SODA returned no rows for the requested window")

        manifest = {
            "source": SODA_ENDPOINT,
            "start_date_inclusive": start_date,
            "end_date_exclusive": end_date,
            "page_size": PAGE_SIZE,
            "max_rows": MAX_ROWS,
            "rows_downloaded": count,
            "pages_downloaded": pages,
            "window_fully_paginated": complete,
        }
        (staged / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        try:
            for local_path in staged.rglob("*"):
                if local_path.is_file():
                    relative = local_path.relative_to(staged).as_posix()
                    content_type = "application/json" if local_path.suffix == ".json" else "application/octet-stream"
                    upload_file(local_path, f"{staged_uri}/{relative}", content_type)
            publish_prefix(staged_uri, partition)
        except Exception:
            delete_prefix(staged_uri)
            raise
    return partition
