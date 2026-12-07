from datetime import datetime

import pytest
from pystac import Asset, Extent, Item, SpatialExtent, TemporalExtent

from ldn.cli_stac_collection import _run_create_collection
from ldn.lulc import _add_lulc_stac_metadata
from ldn.utils import LULC_NODATA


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
    """The collection describes the same classes and asset titles that each LULC item gets."""
    extent = Extent(SpatialExtent([[0, 0, 1, 1]]), TemporalExtent([[datetime(2020, 1, 1), None]]))
    collection = _run_create_collection("lulc", extent, False, True)
    item = Item("t", None, None, datetime(2020, 6, 30), {})
    for name in collection.item_assets:
        item.add_asset(name, Asset(f"{name}.tif"))
    _add_lulc_stac_metadata(item, "https://example.com/models/0-2-2/m.joblib", LULC_NODATA)

    assert collection.id == "ls_lulc"
    assert list(collection.item_assets) == ["classification", *(f"probability_{v}" for v in range(1, 8))]
    for name, definition in collection.item_assets.items():
        assert definition.title == item.assets[name].title
    classes = collection.item_assets["classification"].properties["classification:classes"]
    assert classes == item.assets["classification"].extra_fields["classification:classes"]
