import json
from datetime import datetime
from pathlib import Path

import pytest
from obstore.store import LocalStore
from pystac import Item, ItemCollection
from rustac import read_sync
from typer.testing import CliRunner

from ldn.cli import app
from ldn.cli_stac import create_collection
from ldn.utils import LdnError, source_coop_collection

runner = CliRunner()


def test_source_coop_collection_key_and_links(tmp_path, monkeypatch):
    """Source.Coop's collection is a static file in its product folder, which its self link and items point to. It
    links to the version's STAC-Geoparquet index and the model's STAC item."""
    item = Item("dep_ls_lulc_066_021_2020", None, [0, 0, 1, 1], datetime(2020, 6, 30), {})
    monkeypatch.setattr("ldn.cli_stac.load_stac_geoparquet_features", lambda b, k: ItemCollection([item]))
    monkeypatch.setattr("ldn.cli_stac.s3_store", lambda *_, **__: LocalStore(tmp_path))

    create_collection(
        dataset="lulc",
        single_region=False,
        bucket="us-west-2.opendata.source.coop",
        lulc_version="0-0-1",
        model_version="0-2-2",
    )

    [path] = [p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*.json")]
    assert path == "auspatious/lulc-sids/ls_lulc/collection.json"
    links = json.loads((tmp_path / path).read_text())["links"]
    self_href = next(link["href"] for link in links if link["rel"] == "self")
    # Items link to the same URL (see AwsStacTask).
    assert self_href == f"https://data.source.coop/{path}" == source_coop_collection("ls", "lulc")[1]
    assert [link["href"] for link in links if link["rel"] == "items"] == [
        "https://data.source.coop/auspatious/lulc-sids/ls_lulc/0-0-1/ls_lulc.parquet"
    ]
    # The model's STAC item (see ldn.stac.model_stac_item).
    assert [link["href"] for link in links if link["rel"] == "derived_from"] == [
        "https://data.source.coop/auspatious/lulc-sids/ls_lulc/models/0-2-2/lulc_random_forest_model_0-2-2.stac-item.json"
    ]


class TestIndexToStacGeoparquet:
    """Runs the command on a local folder standing in for the bucket, and reads the index it writes."""

    BUCKET = "dep-public-staging"

    @pytest.fixture
    def bucket_dir(self, tmp_path, monkeypatch) -> Path:
        """A local obstore folder in place of the bucket's S3 store."""
        monkeypatch.setattr("ldn.cli_stac.s3_store", lambda *_, **__: LocalStore(tmp_path))
        return tmp_path

    @staticmethod
    def _put_item(bucket_dir: Path, key: str) -> None:
        """Write a STAC item named after its key."""
        item_id = key.split("/")[-1].removesuffix(".stac-item.json")
        item = Item(item_id, {"type": "Point", "coordinates": [0, 0]}, [0, 0, 0, 0], datetime(2020, 6, 30), {})
        (bucket_dir / key).parent.mkdir(parents=True, exist_ok=True)
        (bucket_dir / key).write_text(json.dumps(item.to_dict()))

    def _index(self, *args: str):
        """Index GeoMAD 0-0-1 in the bucket."""
        return runner.invoke(
            app,
            [
                "stac",
                "index",
                "--dataset",
                "geomad",
                "--geomad-version",
                "0-0-1",
                "--bucket",
                self.BUCKET,
                *args,
            ],
        )

    def test_writes_combined_parquet(self, bucket_dir):
        """Items under both regions' prefixes go into one file. Other files and versions ('0-0-10') are skipped."""
        self._put_item(bucket_dir, "dep_ls_geomad/0-0-1/066/020/2020/dep_ls_geomad_066_020_2020.stac-item.json")
        self._put_item(bucket_dir, "ci_ls_geomad/0-0-1/119/126/2020/ci_ls_geomad_119_126_2020.stac-item.json")
        self._put_item(bucket_dir, "dep_ls_geomad/0-0-10/066/020/2020/dep_ls_geomad_066_020_2020.stac-item.json")
        (bucket_dir / "dep_ls_geomad/0-0-1/066/020/2020/red.tif").write_bytes(b"")

        result = self._index("--no-single-region")

        assert result.exit_code == 0, result.output
        index = read_sync(str(bucket_dir / "ls_geomad/0-0-1/ls_geomad.parquet"))
        assert sorted(item["id"] for item in index["features"]) == [
            "ci_ls_geomad_119_126_2020",
            "dep_ls_geomad_066_020_2020",
        ]

    def test_single_region_owner(self, bucket_dir):
        """--product-owner sets both the prefix that's indexed and the index's key."""
        self._put_item(bucket_dir, "custom_ls_geomad/0-0-1/066/020/2020/custom_ls_geomad_066_020_2020.stac-item.json")
        self._put_item(bucket_dir, "dep_ls_geomad/0-0-1/066/020/2020/dep_ls_geomad_066_020_2020.stac-item.json")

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
