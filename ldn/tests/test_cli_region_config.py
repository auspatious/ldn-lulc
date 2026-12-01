"""Smoke tests verifying CLI region config params wire through to S3ItemPath."""

from unittest.mock import patch

from typer.testing import CliRunner

from ldn.cli import app
from ldn.utils import GEOMAD_VERSION, SOURCE_COOP_BUCKET, SOURCE_COOP_PREFIX_GEOMAD

runner = CliRunner()


class TestPrintTasksRegionConfig:
    """Verify print_tasks passes bucket/owner params through to S3ItemPath."""

    BUCKET = "my-custom-bucket"

    @patch("ldn.cli.get_grid_tiles")
    @patch("ldn.cli._find_stac_items_s3")
    def test_custom_bucket_and_owner_used_in_listing(self, mock_find_stac, mock_get_tiles):
        """Custom bucket/owner should appear in the S3 listing call."""
        mock_get_tiles.return_value = [((66, 22), "pacific")]
        mock_find_stac.return_value = []

        result = runner.invoke(
            app,
            [
                "print-tasks",
                "--years",
                "2020",
                "--region",
                "pacific",
                "--bucket",
                self.BUCKET,
            ],
        )

        assert result.exit_code == 0, result.output
        mock_find_stac.assert_called_once()
        call_args = mock_find_stac.call_args

        assert call_args.args[0] == self.BUCKET
        assert call_args.args[1] == f"dep_ls_geomad/{GEOMAD_VERSION}/"

    @patch("ldn.cli.get_grid_tiles")
    @patch("ldn.cli._find_stac_items_s3")
    def test_default_bucket_is_source_coop(self, mock_find_stac, mock_get_tiles):
        """Without --bucket, tasks are checked against Source.Coop, under its prefix."""
        mock_get_tiles.return_value = [((66, 22), "pacific")]
        mock_find_stac.return_value = []

        result = runner.invoke(app, ["print-tasks", "--years", "2020", "--region", "pacific"])

        assert result.exit_code == 0, result.output
        assert mock_find_stac.call_args.args == (
            SOURCE_COOP_BUCKET,
            f"{SOURCE_COOP_PREFIX_GEOMAD}/dep_ls_geomad/{GEOMAD_VERSION}/",
        )

    @patch("ldn.cli.get_grid_tiles")
    @patch("ldn.cli._find_stac_items_s3")
    def test_product_owner_overrides_region_default(self, mock_find_stac, mock_get_tiles):
        """--product-owner should override the region-derived owner."""
        mock_get_tiles.return_value = [((119, 126), "non-pacific")]
        mock_find_stac.return_value = []

        result = runner.invoke(
            app,
            [
                "print-tasks",
                "--years",
                "2020",
                "--region",
                "non-pacific",
                "--product-owner",
                "override",
                "--bucket",
                "dep-public-staging",
            ],
        )

        assert result.exit_code == 0, result.output
        call_args = mock_find_stac.call_args
        assert call_args.args[0] == "dep-public-staging"
        assert call_args.args[1] == f"override_ls_geomad/{GEOMAD_VERSION}/"

    @patch("ldn.cli.get_grid_tiles")
    @patch("ldn.cli._find_stac_items_s3")
    def test_filter_tasks_lulc_dataset(self, mock_find_stac, mock_get_tiles):
        """--dataset lulc should use lulc prefix."""
        mock_get_tiles.return_value = [((66, 22), "pacific")]
        mock_find_stac.return_value = []

        result = runner.invoke(
            app,
            [
                "print-tasks",
                "--years",
                "2020",
                "--region",
                "pacific",
                "--dataset",
                "lulc",
                "--bucket",
                "dep-public-staging",
            ],
        )

        assert result.exit_code == 0, result.output
        call_args = mock_find_stac.call_args
        assert call_args.args[0] == "dep-public-staging"
        assert call_args.args[1].startswith("dep_ls_lulc/")
        assert call_args.args[1].endswith("/")


class TestIndexToStacGeoparquetRegionConfig:
    """Verify index-to-stac-geoparquet reads and writes under the owner's prefix."""

    def test_custom_owner(self, local_bucket, put_stac_item, read_index_ids):
        """--product-owner sets both the prefix that's indexed and the index's key."""
        put_stac_item(f"custom_ls_geomad/{GEOMAD_VERSION}/066/020/2020/custom_ls_geomad_066_020_2020.stac-item.json")
        put_stac_item(f"dep_ls_geomad/{GEOMAD_VERSION}/066/020/2020/dep_ls_geomad_066_020_2020.stac-item.json")

        result = runner.invoke(
            app,
            [
                "index-to-stac-geoparquet",
                "--dataset",
                "geomad",
                "--single-region",
                "--product-owner",
                "custom",
                "--bucket",
                "my-custom-bucket",
            ],
        )

        assert result.exit_code == 0, result.output
        assert read_index_ids(f"custom_ls_geomad/{GEOMAD_VERSION}/custom_ls_geomad.parquet") == [
            "custom_ls_geomad_066_020_2020"
        ]
