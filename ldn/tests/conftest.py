from collections.abc import Callable

import boto3
import pytest
from moto import mock_aws

from ldn.raster import PROVENANCE_ENV_VARS


@pytest.fixture(autouse=True)
def provenance_env(monkeypatch):
    """The image provenance that GeoMAD and LULC runs require, as the Docker image sets it."""
    for name in PROVENANCE_ENV_VARS:
        monkeypatch.setenv(name, "test")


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
