from datetime import datetime

import pytest
from pystac import Extent, SpatialExtent, TemporalExtent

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
