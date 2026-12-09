import json
from datetime import UTC, datetime

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from pystac import Asset, Extent, Item, Link, SpatialExtent, TemporalExtent
from pystac.extensions.classification import ClassificationExtension
from sklearn.ensemble import RandomForestClassifier

from ldn.stac import (
    add_lulc_stac_metadata,
    build_collection,
    geomad_thumbnail,
    lulc_thumbnail,
    model_stac_item,
    set_asset_titles,
    set_collection,
    stac_providers,
)
from ldn.utils import LULC_NODATA


def test_stac_providers():
    """Source Cooperative hosts when the data is there, otherwise Digital Earth Pacific does."""
    assert [p.name for p in stac_providers("lulc", source_coop=False)] == [
        "Digital Earth Pacific",
        "Auspatious",
        "USGS",
        "NASA",
    ]
    providers = stac_providers("lulc", source_coop=True)
    assert providers[1].name == "Source Cooperative" and providers[0].roles == ["processor"]
    assert providers[2].extra_fields["processing:level"] == "L4"


def test_set_asset_titles():
    """GeoMAD and LULC assets get their titles. Other assets keep theirs."""
    item = Item("t", None, None, datetime(2020, 6, 30), {})
    for name in ["red", "bcmad", "probability_1", "gap_filled"]:
        item.add_asset(name, Asset(f"{name}.tif"))
    item.add_asset("other", Asset("other.tif", title="Kept"))

    set_asset_titles(item)

    assert {name: asset.title for name, asset in item.assets.items()} == {
        "red": "Geomedian red",
        "bcmad": "Bray-Curtis median absolute deviation",
        "probability_1": "Probability of Tree cover (%)",
        "gap_filled": "Gap-fill source year offset",
        "other": "Kept",
    }


def test_set_collection():
    """The item's collection and its link are replaced, not added to."""
    item = Item("t", None, None, datetime(2020, 6, 30), {}, collection="dep_ls_lulc")
    item.add_link(Link("collection", "https://example.com/collections/dep_ls_lulc"))

    set_collection(item, "ls_lulc", "https://example.com/ls_lulc/collection.json")

    assert item.collection_id == "ls_lulc"
    assert [link.href for link in item.links if link.rel == "collection"] == [
        "https://example.com/ls_lulc/collection.json"
    ]


@pytest.mark.parametrize(
    "model_path,model_links",
    [
        (
            "https://example.com/dep_ls_lulc/models/0-2-2/lulc_random_forest_model.joblib",
            ["https://example.com/dep_ls_lulc/models/0-2-2/lulc_random_forest_model_0-2-2.stac-item.json"],
        ),
        # A local model has no public STAC item to link to.
        ("/home/me/ldn/models/0-2-2/lulc_random_forest_model.joblib", []),
    ],
)
def test_add_lulc_stac_metadata(model_path, model_links):
    """The model's STAC item is linked, and the classes are added with nodata using the output nodata value."""
    item = Item(id="t", geometry=None, bbox=None, datetime=datetime(2020, 1, 1), properties={})
    item.add_asset("classification", Asset(href="classification.tif"))
    add_lulc_stac_metadata(item, model_path, nodata_value=0)

    assert [link.href for link in item.links if link.rel == "derived_from"] == model_links
    assert ClassificationExtension.get_schema_uri() in item.stac_extensions
    classes = {c.name: c for c in ClassificationExtension.ext(item.assets["classification"]).classes}
    assert len(classes) == 8
    assert (classes["no_data"].value, classes["no_data"].nodata) == (0, True)
    assert (classes["tree_cover"].value, classes["tree_cover"].title) == (1, "Tree cover")
    assert classes["tree_cover"].color_hint == "006400"


def test_model_stac_item():
    """The model item has the model's classes and feature importances, the training details, and assets next to it."""
    features = pd.DataFrame({"red": [0.0, 1.0, 0.0, 1.0], "ndvi": [0.0, 0.0, 1.0, 1.0]})
    model = RandomForestClassifier(n_estimators=2, random_state=0).fit(features, [1, 3, 1, 3])
    metrics = {"training_data_years": ["2020", "2021"], "training_samples_per_class": {"Tree cover": np.int64(2)}}

    item = model_stac_item(model, "us-west-2.opendata.source.coop", "0-2-2", metrics)

    url = "https://data.source.coop/auspatious/lulc-sids/ls_lulc/models/0-2-2"
    assert item.get_self_href() == f"{url}/lulc_random_forest_model_0-2-2.stac-item.json"
    assert {name: asset.href for name, asset in item.assets.items()} == {
        "model": f"{url}/lulc_random_forest_model.joblib",
        "confusion_matrix": f"{url}/confusion_matrix.png",
    }
    assert item.collection_id == "ls_lulc"
    assert (
        item.get_single_link("collection").href
        == "https://data.source.coop/auspatious/lulc-sids/ls_lulc/collection.json"
    )
    assert (item.common_metadata.start_datetime, item.common_metadata.end_datetime) == (
        datetime(2020, 1, 1, tzinfo=UTC),
        datetime(2021, 12, 31, tzinfo=UTC),
    )
    assert item.properties["classes"] == [1, 3]
    assert list(item.properties["feature_importances"]) == ["red", "ndvi"]
    # NumPy numbers are converted, so the item can be written as JSON.
    assert json.loads(json.dumps(item.to_dict()))["properties"]["training_samples_per_class"] == {"Tree cover": 2}
    item.validate()


def test_lulc_thumbnail():
    """Each class in its colour from the typology, and nodata transparent."""
    data = xr.Dataset({"classification": (("y", "x"), np.array([[1, 6, 255]], dtype="uint8"))})

    rgba = lulc_thumbnail(data)

    assert rgba.isel(y=0).values.T.tolist() == [[0, 100, 0, 255], [0, 100, 200, 255], [0, 0, 0, 0]]


def test_geomad_thumbnail():
    """RGBA, stretched from 7,500 to 12,000, and transparent where a band has no data."""
    pixels = {"red": [[7_500, 12_000, 0]], "green": [[7_500, 12_000, 9_000]], "blue": [[7_500, 12_000, 9_000]]}
    data = xr.Dataset({band: (("y", "x"), np.array(values, dtype="uint16")) for band, values in pixels.items()})

    rgba = geomad_thumbnail(data)

    assert rgba.dtype == "uint8"
    assert rgba.isel(y=0).values.T.tolist() == [[0, 0, 0, 255], [255, 255, 255, 255], [0, 85, 85, 0]]


@pytest.mark.parametrize("source_coop,host", [(True, "Source Cooperative"), (False, "Digital Earth Pacific")])
def test_geomad_collection_host_and_processor(source_coop, host):
    """Source.Coop hosts the data there, otherwise DEP does. Auspatious processes on DEP infrastructure either way."""
    extent = Extent(SpatialExtent([[0, 0, 1, 1]]), TemporalExtent([[datetime(2020, 1, 1), None]]))
    providers = build_collection("geomad", extent, "ls_geomad", source_coop).providers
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
    collection = build_collection("lulc", extent, "ls_lulc", True)
    item = Item("t", None, None, datetime(2020, 6, 30), {})
    item.add_asset("classification", Asset("classification.tif"))
    add_lulc_stac_metadata(item, "https://example.com/models/0-2-2/m.joblib", LULC_NODATA)

    assert collection.id == "ls_lulc"
    assert list(collection.item_assets) == ["classification", *(f"probability_{v}" for v in range(1, 8)), "gap_filled"]
    classes = collection.item_assets["classification"].properties["classification:classes"]
    assert classes == item.assets["classification"].extra_fields["classification:classes"]
