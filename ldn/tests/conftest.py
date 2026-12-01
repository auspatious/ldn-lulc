import json
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

import boto3
import pytest
import rustac
from moto import mock_aws
from obstore.store import LocalStore
from pystac import Item


@pytest.fixture
def s3(monkeypatch):
    """A moto S3 client in us-west-2, where all the buckets are."""
    # moto requires credential env vars to be present.
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    with mock_aws():
        yield boto3.client("s3", region_name="us-west-2")


@pytest.fixture
def create_bucket(s3) -> Callable[[str], None]:
    """Return a function that creates a bucket in moto."""

    def create(bucket: str) -> None:
        """Create the bucket in us-west-2."""
        s3.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": "us-west-2"})

    return create


@pytest.fixture
def local_bucket(tmp_path, monkeypatch) -> Path:
    """A local folder standing in for the S3 bucket that index-to-stac-geoparquet reads and writes."""
    monkeypatch.setattr("ldn.cli.s3_store", lambda *_, **__: LocalStore(tmp_path))
    monkeypatch.setattr("ldn.cli.get_s3_bucket_region", lambda *_: "us-west-2")
    return tmp_path


@pytest.fixture
def put_stac_item(local_bucket) -> Callable[[str], None]:
    """Return a function that writes a minimal STAC item to the local bucket, with its ID taken from the key."""

    def put(key: str) -> None:
        """Write a STAC item at key, which ends in .stac-item.json."""
        item_id = key.split("/")[-1].removesuffix(".stac-item.json")
        item = Item(item_id, {"type": "Point", "coordinates": [0, 0]}, [0, 0, 0, 0], datetime(2020, 1, 1), {})
        (local_bucket / key).parent.mkdir(parents=True, exist_ok=True)
        (local_bucket / key).write_text(json.dumps(item.to_dict()))

    return put


@pytest.fixture
def read_index_ids(local_bucket) -> Callable[[str], list[str]]:
    """Return a function that reads the sorted item IDs from a STAC-Geoparquet file in the local bucket."""

    def read(key: str) -> list[str]:
        """Sorted IDs of the items in the .parquet file at key."""
        return sorted(feature["id"] for feature in rustac.read_sync(str(local_bucket / key))["features"])

    return read
