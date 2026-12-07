import json
from datetime import datetime

import pytest
from pystac import Item
from rustac import read_sync
from rustac.store import LocalStore
from typer.testing import CliRunner

from ldn.cli import app
from ldn.utils import GEOMAD_VERSION, LULC_VERSION, SOURCE_COOP_BUCKET, LdnError

runner = CliRunner()

TILE_ARGS = ["--tile-id", "066_022", "--year", "2020", "--region", "pacific"]


@pytest.mark.parametrize(
    "args,option",
    [
        (["print-tasks", "--years", "2020"], "--bucket"),
        (["index-to-stac-geoparquet", "--dataset", "geomad", "--no-single-region"], "--bucket"),
        (["collection", "create-collection", "--dataset", "geomad", "--no-single-region"], "--bucket"),
        (["geomad", "run", *TILE_ARGS, "--version", "test"], "--bucket"),
        (["lulc", "run", *TILE_ARGS, "--no-single-region-geomad", "--output-bucket", "b"], "--geomad-bucket"),
        (["lulc", "run", *TILE_ARGS, "--no-single-region-geomad", "--geomad-bucket", "b"], "--output-bucket"),
        (
            ["training", "generate-training-data", *TILE_ARGS, "--country-name", "Fiji", "--country-code", "FJI"],
            "--geomad-bucket",
        ),
    ],
)
def test_buckets_are_required(args, option):
    """No command reads or writes a bucket it wasn't given, so a run can't default to a public production bucket."""
    result = runner.invoke(app, args)

    assert result.exit_code == 2
    assert f"Missing option '{option}'" in result.output


def test_cli_help_works_without_aws_credentials():
    """The CLI should import and render help without ambient AWS credentials."""
    result = runner.invoke(app, ["--help"])

    assert result.exit_code == 0, result.output


class TestPrintTasks:
    """print-tasks on a moto bucket where one tile has already been processed for 2020."""

    @pytest.mark.parametrize(
        "args,bucket,existing_key",
        [
            (
                ["--region", "pacific", "--bucket", SOURCE_COOP_BUCKET],
                SOURCE_COOP_BUCKET,
                f"auspatious/geomad-sids/dep_ls_geomad/{GEOMAD_VERSION}/066/022/2020/dep_ls_geomad_066_022_2020"
                ".stac-item.json",
            ),
            (
                ["--region", "pacific", "--bucket", "dep-public-staging"],
                "dep-public-staging",
                f"dep_ls_geomad/{GEOMAD_VERSION}/066/022/2020/dep_ls_geomad_066_022_2020.stac-item.json",
            ),
            (
                ["--region", "non-pacific", "--bucket", "dep-public-staging"],
                "dep-public-staging",
                f"ci_ls_geomad/{GEOMAD_VERSION}/066/022/2020/ci_ls_geomad_066_022_2020.stac-item.json",
            ),
            (
                ["--region", "non-pacific", "--bucket", "dep-public-staging", "--product-owner", "override"],
                "dep-public-staging",
                f"override_ls_geomad/{GEOMAD_VERSION}/066/022/2020/override_ls_geomad_066_022_2020.stac-item.json",
            ),
            (
                ["--region", "pacific", "--bucket", "dep-public-staging", "--dataset", "lulc"],
                "dep-public-staging",
                f"dep_ls_lulc/{LULC_VERSION}/066/022/2020/dep_ls_lulc_066_022_2020.stac-item.json",
            ),
        ],
        ids=["source coop", "dep", "non-pacific owner", "owner override", "lulc"],
    )
    def test_skips_existing(self, s3, create_bucket, monkeypatch, args, bucket, existing_key):
        """Only the tile and year whose STAC item exists (at a key written out here, not built by ldn) is skipped."""
        monkeypatch.setattr("ldn.cli.s3_client", s3)
        monkeypatch.setattr(
            "ldn.cli.get_grid_tiles", lambda format, grids, overwrite: [((66, 22), grids), ((67, 22), grids)]
        )
        create_bucket(bucket)
        s3.put_object(Bucket=bucket, Key=existing_key)

        result = runner.invoke(app, ["print-tasks", "--years", "2020,2021", *args])

        assert result.exit_code == 0, result.output
        region = args[1]
        assert json.loads(result.stdout) == [
            {"id": "67_22", "year": 2020, "region": region},
            {"id": "66_22", "year": 2021, "region": region},
            {"id": "67_22", "year": 2021, "region": region},
        ]

    def test_overwrite_lists_every_task_without_checking(self, monkeypatch):
        """--overwrite doesn't read the bucket."""
        monkeypatch.setattr("ldn.cli.get_grid_tiles", lambda format, grids, overwrite: [((66, 22), grids)])

        result = runner.invoke(app, ["print-tasks", "--years", "2020", "--bucket", "b", "--overwrite"])

        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout) == [{"id": "66_22", "year": 2020, "region": "all"}]


class TestIndexToStacGeoparquet:
    """Runs the command on moto S3, writing the index to a local folder standing in for the bucket."""

    BUCKET = "dep-public-staging"

    @pytest.fixture
    def bucket_dir(self, s3, create_bucket, tmp_path, monkeypatch):
        """Use moto for listing and reading the STAC items, and a local folder for the written index."""
        create_bucket(self.BUCKET)
        monkeypatch.setattr("ldn.cli.s3_client", s3)
        monkeypatch.setattr("ldn.cli.get_credential_provider", lambda: None)
        monkeypatch.setattr("ldn.cli.rustac.store.S3Store", lambda bucket, credential_provider: LocalStore(tmp_path))
        return tmp_path

    def _put_item(self, s3, key: str) -> None:
        """Write a STAC item named after its key."""
        item_id = key.split("/")[-1].removesuffix(".stac-item.json")
        item = Item(item_id, {"type": "Point", "coordinates": [0, 0]}, [0, 0, 0, 0], datetime(2020, 6, 30), {})
        s3.put_object(Bucket=self.BUCKET, Key=key, Body=json.dumps(item.to_dict()))

    def _index(self, *args: str):
        """Index GeoMAD 0-0-1 in the bucket."""
        return runner.invoke(
            app,
            [
                "index-to-stac-geoparquet",
                "--dataset",
                "geomad",
                "--geomad-version",
                "0-0-1",
                "--bucket",
                self.BUCKET,
                *args,
            ],
        )

    def test_writes_combined_parquet(self, s3, bucket_dir):
        """Items under both regions' prefixes go into one file. Other files and versions ('0-0-10') are skipped."""
        self._put_item(s3, "dep_ls_geomad/0-0-1/066/020/2020/dep_ls_geomad_066_020_2020.stac-item.json")
        self._put_item(s3, "ci_ls_geomad/0-0-1/119/126/2020/ci_ls_geomad_119_126_2020.stac-item.json")
        self._put_item(s3, "dep_ls_geomad/0-0-10/066/020/2020/dep_ls_geomad_066_020_2020.stac-item.json")
        s3.put_object(Bucket=self.BUCKET, Key="dep_ls_geomad/0-0-1/066/020/2020/red.tif", Body=b"")

        result = self._index("--no-single-region")

        assert result.exit_code == 0, result.output
        index = read_sync(str(bucket_dir / "ls_geomad/0-0-1/ls_geomad.parquet"))
        assert sorted(item["id"] for item in index["features"]) == [
            "ci_ls_geomad_119_126_2020",
            "dep_ls_geomad_066_020_2020",
        ]

    def test_single_region_owner(self, s3, bucket_dir):
        """--product-owner sets both the prefix that's indexed and the index's key."""
        self._put_item(s3, "custom_ls_geomad/0-0-1/066/020/2020/custom_ls_geomad_066_020_2020.stac-item.json")
        self._put_item(s3, "dep_ls_geomad/0-0-1/066/020/2020/dep_ls_geomad_066_020_2020.stac-item.json")

        result = self._index("--single-region", "--product-owner", "custom")

        assert result.exit_code == 0, result.output
        index = read_sync(str(bucket_dir / "custom_ls_geomad/0-0-1/custom_ls_geomad.parquet"))
        assert [item["id"] for item in index["features"]] == ["custom_ls_geomad_066_020_2020"]

    def test_raises_when_no_items_found(self, bucket_dir):
        """No index is written without items."""
        result = self._index("--no-single-region")

        assert isinstance(result.exception, LdnError)
        assert "No STAC items" in str(result.exception)
        assert not list(bucket_dir.rglob("*.parquet"))
