import json
from datetime import UTC, datetime
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest
from pystac import Asset, Collection, Extent, Item, ItemCollection, SpatialExtent, TemporalExtent
from pystac.extensions.classification import ClassificationExtension
from sklearn.ensemble import RandomForestClassifier

from ldn.cli_collection import _run_create_collection, create_collection, model_stac_item
from ldn.lulc import _add_lulc_stac_metadata
from ldn.utils import LdnError


def test_geomad_collection_host_and_processor():
    """Source.Coop hosts the collection. Auspatious processes it on DEP infrastructure."""
    extent = Extent(SpatialExtent([[0, 0, 1, 1]]), TemporalExtent([[datetime(2020, 1, 1), None]]))
    collection = _run_create_collection("geomad", extent, "ls_geomad")
    assert collection.id == "ls_geomad"
    providers = collection.providers
    assert [p.name for p in providers if "host" in p.roles] == ["Source Cooperative"]
    assert next(p for p in providers if p.name == "Source Cooperative").url == (
        "https://source.coop/auspatious/geomad-sids"
    )
    assert "processor" in next(p for p in providers if p.name == "Digital Earth Pacific").roles
    processor = next(p for p in providers if p.name == "Auspatious")
    assert processor.extra_fields["processing:facility"] == "Digital Earth Pacific"


def test_lulc_collection_item_assets_match_the_items():
    """The collection describes the same classes and asset titles that each LULC item gets."""
    extent = Extent(SpatialExtent([[0, 0, 1, 1]]), TemporalExtent([[datetime(2020, 1, 1), None]]))
    collection = _run_create_collection("lulc", extent, "ls_lulc")
    item = Item("t", None, None, datetime(2020, 6, 30), {})
    for name in collection.item_assets:
        item.add_asset(name, Asset(f"{name}.tif"))
    _add_lulc_stac_metadata(item, "https://example.com/models/0-2-2/m.joblib", nodata_value=255)

    assert ClassificationExtension.get_schema_uri() in collection.stac_extensions
    assert list(collection.item_assets) == ["classification", *(f"probability_{v}" for v in range(1, 8))]
    for name, definition in collection.item_assets.items():
        assert definition.title == item.assets[name].title
    classes = collection.item_assets["classification"].properties["classification:classes"]
    assert classes == item.assets["classification"].extra_fields["classification:classes"]


def test_create_collection_raises_for_dep_buckets():
    """Collections in DEP's buckets are managed by dep-stac."""
    with pytest.raises(LdnError, match="dep-stac"):
        create_collection(dataset="geomad", bucket="dep-public-staging")


@pytest.mark.parametrize(
    "dataset,key,model_links",
    [
        ("geomad", "auspatious/geomad-sids/ls_geomad", []),
        (
            "lulc",
            "auspatious/lulc-sids/ls_lulc",
            [
                "https://data.source.coop/auspatious/lulc-sids/ls_lulc/models/0-2-2/"
                "lulc_random_forest_model_0-2-2.stac-item.json"
            ],
        ),
    ],
)
def test_create_collection_links(monkeypatch, dataset, key, model_links):
    """On Source.Coop the collection is a static file next to the index. It links to itself, the version's
    STAC-Geoparquet index, and for LULC the model's STAC item."""
    item = Item(f"ci_ls_{dataset}_001_001_2020", None, [0, 0, 1, 1], datetime(2020, 6, 30), {})
    monkeypatch.setattr("ldn.cli_collection.load_stac_geoparquet_features", lambda bucket, key: ItemCollection([item]))
    monkeypatch.setattr(Collection, "validate", lambda self: [])
    puts = []
    monkeypatch.setattr("ldn.cli_collection.s3_client", MagicMock(put_object=lambda **kwargs: puts.append(kwargs)))

    create_collection(
        dataset=dataset,
        bucket="us-west-2.opendata.source.coop",
        sensor="ls",
        geomad_version="0-2-1",
        lulc_version="0-2-1",
        model_version="0-2-2",
    )

    [put] = puts
    assert put["Key"] == f"{key}/collection.json"
    links = json.loads(put["Body"])["links"]
    hrefs = {rel: [link["href"] for link in links if link["rel"] == rel] for rel in ["self", "items", "derived_from"]}
    assert hrefs == {
        "self": [f"https://data.source.coop/{key}/collection.json"],
        "items": [f"https://data.source.coop/{key}/0-2-1/ls_{dataset}.parquet"],
        "derived_from": model_links,
    }


def test_model_stac_item():
    """The model item has the model's classes and feature importances, the training details, and assets next to it."""
    features = pd.DataFrame({"red": [0.0, 1.0, 0.0, 1.0], "ndvi": [0.0, 0.0, 1.0, 1.0]})
    model = RandomForestClassifier(n_estimators=2, random_state=0).fit(features, [1, 3, 1, 3])
    metrics = {"training_data_years": ["2020", "2021"], "training_samples_per_class": {"Tree cover": np.int64(2)}}

    item = model_stac_item(model, "us-west-2.opendata.source.coop", "0-2-2", metrics)

    url = "https://data.source.coop/auspatious/lulc-sids/ls_lulc/models/0-2-2"
    assert item.id == "lulc_random_forest_model_0-2-2"
    assert item.get_self_href() == f"{url}/lulc_random_forest_model_0-2-2.stac-item.json"
    assert {name: asset.href for name, asset in item.assets.items()} == {
        "model": f"{url}/lulc_random_forest_model.joblib",
        "confusion_matrix": f"{url}/confusion_matrix.png",
    }
    assert (item.common_metadata.start_datetime, item.common_metadata.end_datetime) == (
        datetime(2020, 1, 1, tzinfo=UTC),
        datetime(2021, 12, 31, tzinfo=UTC),
    )
    assert item.properties["classes"] == [1, 3]
    assert list(item.properties["feature_importances"]) == ["red", "ndvi"]
    # NumPy numbers are converted, so the item can be written as JSON.
    assert json.loads(json.dumps(item.to_dict()))["properties"]["training_samples_per_class"] == {"Tree cover": 2}
