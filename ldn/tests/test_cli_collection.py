import json
from datetime import datetime
from unittest.mock import MagicMock

import pytest
from pystac import Collection, Extent, Item, ItemCollection, SpatialExtent, TemporalExtent

from ldn.cli_collection import _run_create_collection, create_collection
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


def test_create_collection_raises_for_dep_buckets():
    """Collections in DEP's buckets are managed by dep-stac."""
    with pytest.raises(LdnError, match="dep-stac"):
        create_collection(dataset="geomad", bucket="dep-public-staging")


def test_create_collection_links_to_where_it_is_written(monkeypatch):
    """On Source.Coop the collection is a static file next to the index, and its self link is that file's URL."""
    item = Item("ci_ls_geomad_001_001_2020", None, [0, 0, 1, 1], datetime(2020, 6, 30), {})
    monkeypatch.setattr("ldn.cli_collection.load_stac_geoparquet_features", lambda bucket, key: ItemCollection([item]))
    monkeypatch.setattr(Collection, "validate", lambda self: [])
    puts = []
    monkeypatch.setattr("ldn.cli_collection.s3_client", MagicMock(put_object=lambda **kwargs: puts.append(kwargs)))

    create_collection(
        dataset="geomad", bucket="us-west-2.opendata.source.coop", sensor="ls", geomad_version="0-2-1", lulc_version=""
    )

    [put] = puts
    assert put["Key"] == "auspatious/geomad-sids/ls_geomad/collection.json"
    links = json.loads(put["Body"])["links"]
    assert next(link["href"] for link in links if link["rel"] == "self") == f"https://data.source.coop/{put['Key']}"
