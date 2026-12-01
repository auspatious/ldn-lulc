from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from ldn.cli import (
    _find_stac_items_s3,
    app,
    index_to_stac_geoparquet,
)

# Shared fixture


runner = CliRunner()


def test_cli_help_works_without_aws_credentials():
    """The CLI should import and render help without ambient AWS credentials."""
    result = runner.invoke(app, ["--help"])

    assert result.exit_code == 0, result.output


def test_credential_provider_raises_when_used_without_aws_credentials(monkeypatch):
    """get_credential_provider() should still fail when actually invoked with no
    AWS credentials present - confirming the fix only defers the check, it doesn't
    silently swallow missing credentials at the point they're actually needed."""
    from ldn import aws as aws_module

    monkeypatch.setattr(aws_module.aws_session, "get_credentials", lambda: None)
    aws_module.get_credential_provider.cache_clear()

    with pytest.raises(ValueError, match=r"Received None from session\.get_credentials"):
        aws_module.get_credential_provider()


# _find_stac_items_s3


class TestFindStacItemsS3:
    @patch("ldn.cli.s3_client")
    def test_returns_matching_keys(self, mock_s3_client):
        paginator = MagicMock()
        paginator.paginate.return_value = [
            {
                "Contents": [
                    {"Key": "prefix/a.stac-item.json"},
                    {"Key": "prefix/b.tif"},
                    {"Key": "prefix/c.stac-item.json"},
                ]
            }
        ]
        mock_s3_client.get_paginator.return_value = paginator
        result = _find_stac_items_s3("my-bucket", "prefix/")
        assert result == ["prefix/a.stac-item.json", "prefix/c.stac-item.json"]

    @patch("ldn.cli.s3_client")
    def test_empty_when_no_matches(self, mock_s3_client):
        paginator = MagicMock()
        paginator.paginate.return_value = [{"Contents": [{"Key": "prefix/a.tif"}, {"Key": "prefix/b.parquet"}]}]
        mock_s3_client.get_paginator.return_value = paginator
        assert _find_stac_items_s3("my-bucket", "prefix/") == []

    @patch("ldn.cli.s3_client")
    def test_filters_stac_suffix_only(self, mock_s3_client):
        paginator = MagicMock()
        paginator.paginate.return_value = [{"Contents": [{"Key": "a.parquet"}, {"Key": "b.stac-item.json"}]}]
        mock_s3_client.get_paginator.return_value = paginator
        assert _find_stac_items_s3("bucket", "prefix/") == ["b.stac-item.json"]

    @patch("ldn.cli.s3_client")
    def test_handles_multiple_pages(self, mock_s3_client):
        paginator = MagicMock()
        paginator.paginate.return_value = [
            {"Contents": [{"Key": "a.stac-item.json"}]},
            {"Contents": [{"Key": "b.stac-item.json"}, {"Key": "c.tif"}]},
        ]
        mock_s3_client.get_paginator.return_value = paginator
        assert _find_stac_items_s3("bucket", "prefix/") == ["a.stac-item.json", "b.stac-item.json"]


class TestIndexToStacGeoparquet:
    """Runs the command on a local folder standing in for the bucket, and reads the parquet file it writes."""

    def _index(self):
        """Index the GeoMAD items of both regions on DEP staging."""
        index_to_stac_geoparquet(
            dataset="geomad",
            geomad_version="0-0-1",
            lulc_version="0-0-1",
            bucket="dep-public-staging",
            product_owner=None,
            single_region=False,
            sensor="ls",
        )

    def test_writes_combined_parquet(self, local_bucket, put_stac_item, read_index_ids):
        """Items under both regions' prefixes go into one file. Other files and versions are skipped."""
        put_stac_item("dep_ls_geomad/0-0-1/066/020/2020/dep_ls_geomad_066_020_2020.stac-item.json")
        put_stac_item("ci_ls_geomad/0-0-1/119/126/2020/ci_ls_geomad_119_126_2020.stac-item.json")
        put_stac_item("dep_ls_geomad/0-0-2/066/020/2020/dep_ls_geomad_066_020_2020_v2.stac-item.json")
        (local_bucket / "dep_ls_geomad/0-0-1/066/020/2020/red.tif").write_bytes(b"")

        self._index()

        assert read_index_ids("ls_geomad/0-0-1/ls_geomad.parquet") == [
            "ci_ls_geomad_119_126_2020",
            "dep_ls_geomad_066_020_2020",
        ]

    def test_raises_when_no_items_found(self, local_bucket):
        """dep-tools won't write an empty index."""
        with pytest.raises(ValueError, match="No STAC items"):
            self._index()
