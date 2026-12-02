import io
import json
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from ldn.cli import (
    _find_stac_items_s3,
    _load_stac_docs,
    app,
    index_to_stac_geoparquet,
)
from ldn.utils import LdnError

# Shared fixture


runner = CliRunner()

TILE_ARGS = ["--tile-id", "066_022", "--year", "2020", "--region", "pacific"]


@pytest.mark.parametrize(
    "args,option",
    [
        (["print-tasks", "--years", "2020"], "--bucket"),
        (["index-to-stac-geoparquet", "--dataset", "geomad"], "--bucket"),
        (["collection", "create-collection", "--dataset", "geomad"], "--bucket"),
        (["geomad", "run", *TILE_ARGS, "--version", "test"], "--bucket"),
        (["lulc", "run", *TILE_ARGS, "--output-bucket", "b"], "--geomad-bucket"),
        (["lulc", "run", *TILE_ARGS, "--geomad-bucket", "b"], "--output-bucket"),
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


# _load_stac_docs


class TestLoadStacDocs:
    @patch("ldn.cli.s3_client.get_object")
    def test_returns_parsed_dicts(self, mock_get_object):
        docs = [{"id": "t0"}, {"id": "t1"}]

        payloads = {
            "0": docs[0],
            "1": docs[1],
        }

        def _fake_get_object(Bucket, Key):
            return {"Body": io.BytesIO(json.dumps(payloads[Key]).encode("utf-8"))}

        mock_get_object.side_effect = _fake_get_object
        result = _load_stac_docs("bucket", ["0", "1"])

        assert result == docs
        assert mock_get_object.call_count == 2

    @patch("ldn.cli.s3_client.get_object")
    def test_preserves_order(self, mock_get_object):
        def _fake_get_object(Bucket, Key):
            return {"Body": io.BytesIO(json.dumps({"id": Key}).encode("utf-8"))}

        mock_get_object.side_effect = _fake_get_object
        keys = [str(i) for i in range(5)]
        result = _load_stac_docs("bucket", keys)
        assert [d["id"] for d in result] == [str(i) for i in range(5)]

    @patch("ldn.cli.s3_client.get_object")
    def test_empty_keys_returns_empty(self, mock_get_object):
        assert _load_stac_docs("bucket", []) == []
        mock_get_object.assert_not_called()


class TestIndexToStacGeoparquet:
    @pytest.mark.parametrize(
        "bucket,listed,index",
        [
            # DEP's buckets hold the Pacific.
            ("dep-public-staging", ["dep_ls_geomad/0-0-1/"], "dep_ls_geomad/0-0-1/dep_ls_geomad.parquet"),
            # Source.Coop holds both regions, in one index.
            (
                "us-west-2.opendata.source.coop",
                ["auspatious/geomad-sids/dep_ls_geomad/0-0-1/", "auspatious/geomad-sids/ci_ls_geomad/0-0-1/"],
                "auspatious/geomad-sids/ls_geomad/0-0-1/ls_geomad.parquet",
            ),
        ],
    )
    @patch("ldn.cli.write_sync")
    @patch("ldn.cli.get_credential_provider", return_value=None)
    @patch("ldn.cli.rustac.store.S3Store")
    @patch("ldn.cli._load_stac_docs")
    @patch("ldn.cli._find_stac_items_s3")
    def test_writes_the_buckets_index(
        self, mock_find, mock_load, mock_store, mock_get_cred, mock_write, bucket, listed, index
    ):
        """The version folders of the regions in the bucket are listed (with a trailing slash, so '0-0-10' isn't), and
        all their items go into the bucket's one index."""
        mock_find.side_effect = lambda bucket, prefix: [f"{prefix}a.stac-item.json"]
        mock_load.side_effect = lambda bucket, keys: [{"id": key} for key in keys]

        index_to_stac_geoparquet(
            dataset="geomad",
            geomad_version="0-0-1",
            lulc_version="0-0-1",
            bucket=bucket,
            sensor="ls",
        )

        assert [c.args for c in mock_find.call_args_list] == [(bucket, prefix) for prefix in listed]
        assert mock_write.call_args[0][0] == index
        assert mock_write.call_args[0][1] == [{"id": f"{prefix}a.stac-item.json"} for prefix in listed]
        assert mock_write.call_args.kwargs["store"] == mock_store.return_value

    @patch("ldn.cli.write_sync")
    @patch("ldn.cli._find_stac_items_s3")
    def test_raises_when_a_region_has_no_items(self, mock_find, mock_write):
        """A partial Source.Coop index (e.g. no non-Pacific items) isn't written."""
        mock_find.side_effect = lambda bucket, prefix: [] if "ci_ls_geomad" in prefix else [f"{prefix}a.stac-item.json"]
        with pytest.raises(LdnError, match="ci_ls_geomad"):
            index_to_stac_geoparquet(
                dataset="geomad",
                geomad_version="0-0-1",
                lulc_version="0-0-1",
                bucket="us-west-2.opendata.source.coop",
                sensor="ls",
            )

        mock_write.assert_not_called()

    @patch("ldn.cli.write_sync")
    @patch("ldn.cli._find_stac_items_s3", return_value=[])
    def test_raises_when_no_items_found(self, mock_find, mock_write):
        with pytest.raises(LdnError, match="No STAC items found"):
            index_to_stac_geoparquet(
                dataset="geomad",
                geomad_version="0-0-1",
                lulc_version="0-0-1",
                bucket="dep-public-staging",
                sensor="ls",
            )

        mock_write.assert_not_called()
