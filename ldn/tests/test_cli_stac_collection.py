import json
from datetime import datetime

import pytest
from obstore.store import LocalStore
from pystac import Asset, Extent, Item, ItemCollection, SpatialExtent, TemporalExtent

from ldn.cli_stac_collection import _run_create_collection, create_collection
from ldn.lulc import _add_lulc_stac_metadata
from ldn.utils import LULC_NODATA, source_coop_collection


@pytest.mark.parametrize("source_coop,host", [(True, "Source Cooperative"), (False, "Digital Earth Pacific")])
def test_geomad_collection_host_and_processor(source_coop, host):
    """Source.Coop hosts the data there, otherwise DEP does. Auspatious processes on DEP infrastructure either way."""
    extent = Extent(SpatialExtent([[0, 0, 1, 1]]), TemporalExtent([[datetime(2020, 1, 1), None]]))
    providers = _run_create_collection("geomad", extent, False, source_coop).providers
    assert [p.name for p in providers if "host" in p.roles] == [host]
    assert "processor" in next(p for p in providers if p.name == "Digital Earth Pacific").roles
    if source_coop:
        assert next(p for p in providers if p.name == "Source Cooperative").url == (
            "https://source.coop/auspatious/geomad-sids"
        )
    processor = next(p for p in providers if p.name == "Auspatious")
    assert processor.extra_fields["processing:facility"] == "Digital Earth Pacific"


def test_lulc_collection_classes_match_the_items():
    """The collection describes the same assets and classes that each LULC item gets."""
    extent = Extent(SpatialExtent([[0, 0, 1, 1]]), TemporalExtent([[datetime(2020, 1, 1), None]]))
    collection = _run_create_collection("lulc", extent, False, True)
    item = Item("t", None, None, datetime(2020, 6, 30), {})
    item.add_asset("classification", Asset("classification.tif"))
    _add_lulc_stac_metadata(item, "https://example.com/models/0-2-2/m.joblib", LULC_NODATA)

    assert collection.id == "ls_lulc"
    assert list(collection.item_assets) == ["classification", *(f"probability_{v}" for v in range(1, 8)), "gap_filled"]
    classes = collection.item_assets["classification"].properties["classification:classes"]
    assert classes == item.assets["classification"].extra_fields["classification:classes"]


def test_source_coop_collection_key_and_links(tmp_path, monkeypatch):
    """Source.Coop's collection is a static file in its product folder, which its self link and items point to. It
    links to the version's STAC-Geoparquet index and the model's STAC item."""
    item = Item("dep_ls_lulc_066_021_2020", None, [0, 0, 1, 1], datetime(2020, 6, 30), {})
    monkeypatch.setattr("ldn.cli_stac_collection.load_stac_geoparquet_features", lambda b, k: ItemCollection([item]))
    monkeypatch.setattr("ldn.cli_stac_collection.s3_store", lambda *_, **__: LocalStore(tmp_path))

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
    # The model's STAC item (see ldn.lulc.model_stac_item).
    assert [link["href"] for link in links if link["rel"] == "derived_from"] == [
        "https://data.source.coop/auspatious/lulc-sids/ls_lulc/models/0-2-2/lulc_random_forest_model_0-2-2.stac-item.json"
    ]
