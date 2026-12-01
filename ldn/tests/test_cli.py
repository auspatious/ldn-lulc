import json

import pytest
from typer.testing import CliRunner

from ldn.cli import app
from ldn.utils import GEOMAD_VERSION, LULC_VERSION, SOURCE_COOP_BUCKET

runner = CliRunner()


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
                ["--region", "pacific"],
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
        ids=["source coop default", "dep", "non-pacific owner", "owner override", "lulc"],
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

        result = runner.invoke(app, ["print-tasks", "--years", "2020", "--overwrite"])

        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout) == [{"id": "66_22", "year": 2020, "region": "all"}]


class TestIndexToStacGeoparquet:
    """Runs the command on a local folder standing in for the bucket, and reads the parquet file it writes."""

    @staticmethod
    def _index(*args: str):
        """Index GeoMAD 0-0-1 on DEP staging."""
        result = runner.invoke(
            app,
            [
                "index-to-stac-geoparquet",
                "--dataset",
                "geomad",
                "--geomad-version",
                "0-0-1",
                "--bucket",
                "dep-public-staging",
                *args,
            ],
        )
        return result

    def test_writes_combined_parquet(self, local_bucket, put_stac_item, read_index_ids):
        """Items under both regions' prefixes go into one file. Other files and versions are skipped."""
        put_stac_item("dep_ls_geomad/0-0-1/066/020/2020/dep_ls_geomad_066_020_2020.stac-item.json")
        put_stac_item("ci_ls_geomad/0-0-1/119/126/2020/ci_ls_geomad_119_126_2020.stac-item.json")
        put_stac_item("dep_ls_geomad/0-0-2/066/020/2020/dep_ls_geomad_066_020_2020_v2.stac-item.json")
        (local_bucket / "dep_ls_geomad/0-0-1/066/020/2020/red.tif").write_bytes(b"")

        result = self._index("--no-single-region")

        assert result.exit_code == 0, result.output
        assert read_index_ids("ls_geomad/0-0-1/ls_geomad.parquet") == [
            "ci_ls_geomad_119_126_2020",
            "dep_ls_geomad_066_020_2020",
        ]

    def test_single_region_owner(self, local_bucket, put_stac_item, read_index_ids):
        """--product-owner sets both the prefix that's indexed and the index's key."""
        put_stac_item("custom_ls_geomad/0-0-1/066/020/2020/custom_ls_geomad_066_020_2020.stac-item.json")
        put_stac_item("dep_ls_geomad/0-0-1/066/020/2020/dep_ls_geomad_066_020_2020.stac-item.json")

        result = self._index("--single-region", "--product-owner", "custom")

        assert result.exit_code == 0, result.output
        assert read_index_ids("custom_ls_geomad/0-0-1/custom_ls_geomad.parquet") == ["custom_ls_geomad_066_020_2020"]

    def test_raises_when_no_items_found(self, local_bucket):
        """dep-tools won't write an empty index."""
        result = self._index("--no-single-region")

        assert isinstance(result.exception, ValueError)
        assert "No STAC items" in str(result.exception)
