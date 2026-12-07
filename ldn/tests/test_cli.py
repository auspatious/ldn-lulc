import json

import pytest
from obstore.store import LocalStore
from typer.testing import CliRunner

from ldn.cli import app
from ldn.utils import GEOMAD_VERSION, LULC_VERSION, SOURCE_COOP_BUCKET

runner = CliRunner()

TILE_ARGS = ["--tile-id", "066_022", "--year", "2020", "--region", "pacific"]


@pytest.mark.parametrize(
    "args,option",
    [
        (["print-tasks", "--years", "2020"], "--bucket"),
        (["stac", "index", "--dataset", "geomad", "--no-single-region"], "--bucket"),
        (["stac", "create-collection", "--dataset", "geomad", "--no-single-region"], "--bucket"),
        (["geomad", "run", *TILE_ARGS], "--output-bucket"),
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


@pytest.mark.parametrize("command", [["geomad", "run"], ["lulc", "run"], ["training", "generate-training-data"]])
def test_year_must_be_covered(command):
    """Years outside the products' 2000 to 2025 are refused before anything runs."""
    result = runner.invoke(app, [*command, "--tile-id", "066_022", "--year", "1999", "--region", "pacific"])

    assert result.exit_code == 2
    assert "Must be from 2000 to 2025" in result.output


def test_cli_help_works_without_aws_credentials():
    """The CLI should import and render help without ambient AWS credentials."""
    result = runner.invoke(app, ["--help"])

    assert result.exit_code == 0, result.output


class TestPrintTasks:
    """print-tasks on a local folder standing in for the bucket, where one tile has already been processed for 2020."""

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
    def test_skips_existing(self, tmp_path, monkeypatch, args, bucket, existing_key):
        """Only the tile and year whose STAC item exists (at a key written out here, not built by ldn) is skipped."""
        monkeypatch.setattr("ldn.tasks.s3_store", lambda *_, **__: LocalStore(tmp_path / bucket))
        monkeypatch.setattr(
            "ldn.tasks.get_grid_tiles", lambda format, grids, overwrite: [((66, 22), grids), ((67, 22), grids)]
        )
        (tmp_path / bucket / existing_key).parent.mkdir(parents=True)
        (tmp_path / bucket / existing_key).write_text("{}")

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
        monkeypatch.setattr("ldn.tasks.get_grid_tiles", lambda format, grids, overwrite: [((66, 22), grids)])

        result = runner.invoke(app, ["print-tasks", "--years", "2020", "--bucket", "b", "--overwrite"])

        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout) == [{"id": "66_22", "year": 2020, "region": "all"}]
