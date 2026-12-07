import json
from datetime import datetime

from obstore.store import LocalStore
from pystac import Item, ItemCollection

from ldn.cli_stac_collection import create_collection
from ldn.utils import source_coop_collection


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
    # The model's STAC item (see ldn.stac.model_stac_item).
    assert [link["href"] for link in links if link["rel"] == "derived_from"] == [
        "https://data.source.coop/auspatious/lulc-sids/ls_lulc/models/0-2-2/lulc_random_forest_model_0-2-2.stac-item.json"
    ]
