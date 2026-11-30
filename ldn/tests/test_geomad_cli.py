import boto3
import pytest
from moto import mock_aws
from typer.testing import CliRunner

from ldn.cli_geomad import geomad_app

TILE_ID = "010_020"
YEAR = "2025"
VERSION = "integration-test"

# One bucket of each kind (see ldn.utils), with the STAC item key each should get. Written out, rather than built with
# the same path code as the CLI, so a path bug fails the test.
BUCKET_KEYS = {
    "dep-public-staging": f"dep_ls_geomad/{VERSION}/010/020/{YEAR}/dep_ls_geomad_010_020_{YEAR}.stac-item.json",
    "data.ldn.auspatious.com": f"dep_ls_geomad/{VERSION}/010/020/{YEAR}/dep_ls_geomad_010_020_{YEAR}.stac-item.json",
    "us-west-2.opendata.source.coop": f"auspatious/geomad-sids/dep_ls_geomad/{VERSION}/010/020/{YEAR}/"
    f"dep_ls_geomad_010_020_{YEAR}.stac-item.json",
}


@pytest.fixture(params=BUCKET_KEYS)
def bucket(request, monkeypatch):
    """Create the bucket in moto and return its name."""
    # moto requires credential env vars to be present.
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-west-2")
        s3.create_bucket(Bucket=request.param, CreateBucketConfiguration={"LocationConstraint": "us-west-2"})
        # cli_geomad uses moto S3 and never attempts a real SSO refresh.
        monkeypatch.setattr("ldn.cli_geomad.s3_client", s3)
        monkeypatch.setattr("ldn.cli_geomad.configure_s3_access_profile", lambda: None)
        yield request.param


@pytest.fixture
def task_runs(monkeypatch):
    """Stub the GeoMAD task to write an empty STAC item, and return the list of item keys it wrote."""
    runs = []
    monkeypatch.setattr("ldn.cli_geomad._count_scenes", lambda **_: 25)

    def fake_run(self):
        """Write an empty STAC item where the real task would."""
        key = self.stac_writer._itempath.stac_path(self.id, absolute=False)
        boto3.client("s3", region_name="us-west-2").put_object(Bucket=self.stac_writer._itempath.bucket, Key=key)
        runs.append(key)
        return [key]

    monkeypatch.setattr("ldn.cli_geomad.AwsStacTask.run", fake_run)
    return runs


def _run(bucket: str, *extra: str):
    """Run the GeoMAD CLI for the test tile and year on a bucket, with any extra options."""
    args = ["--tile-id", TILE_ID, "--year", YEAR, "--version", VERSION, "--region", "pacific", "--integration-test"]
    return CliRunner().invoke(geomad_app, [*args, "--bucket", bucket, *extra])


def test_geomad_run_and_skip(bucket, task_runs):
    """The first run writes the STAC item at the bucket's key, and a second run without --overwrite skips the tile."""
    result = _run(bucket, "--overwrite")
    assert result.exit_code == 0, result.output
    keys = [o["Key"] for o in boto3.client("s3").list_objects_v2(Bucket=bucket)["Contents"]]
    assert keys == [BUCKET_KEYS[bucket]]

    result = _run(bucket)
    assert result.exit_code == 0, result.output
    assert task_runs == [BUCKET_KEYS[bucket]]
