from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import xarray as xr
from dask.distributed import KilledWorker
from dep_tools.exceptions import EmptyCollectionError
from odc.geo.geobox import GeoBox
from pyproj import Transformer
from pystac import Asset, Item, ItemCollection

from ldn.pipeline import (
    EXIT_OOM,
    EXIT_SKIP,
    AwsStacTask,
    PrefixedS3ItemPath,
    SkipTask,
    build_pipeline_components,
    run_task,
    task_geobox,
)
from ldn.stac import visualisation_link
from ldn.utils import LdnError


def _non_am_geobox() -> GeoBox:
    """A small EPSG:3832 geobox at 170E, 18S, away from the antimeridian."""
    x, y = Transformer.from_crs("EPSG:4326", "EPSG:3832", always_xy=True).transform(170.0, -18.0)
    return GeoBox.from_bbox((x - 150, y - 150, x + 150, y + 150), "EPSG:3832", resolution=30)


TILE = (66, 22)


STAC_KEY = "dep_ls_geomad/0-0-1/066/022/2025/dep_ls_geomad_066_022_2025.stac-item.json"


@pytest.mark.parametrize("key_prefix", [None, "/auspatious/geomad-sids/"])
def test_prefixed_item_path(key_prefix):
    """The key prefix (slashes stripped) goes before the dep-tools path, and the full path prefix before both."""
    itempath = PrefixedS3ItemPath(
        key_prefix=key_prefix,
        prefix="dep",
        bucket="b",
        sensor="ls",
        dataset_id="geomad",
        version="0-0-1",
        time="2025",
        full_path_prefix="https://example.com",
    )
    key = f"auspatious/geomad-sids/{STAC_KEY}" if key_prefix else STAC_KEY
    assert itempath.stac_path(TILE) == key
    assert itempath.stac_path(TILE, absolute=True) == f"https://example.com/{key}"
    assert itempath.path(TILE, "red", absolute=True) == f"https://example.com/{key}".replace(
        ".stac-item.json", "_red.tif"
    )


def _build(bucket: str, source_coop_prefix: str | None, overwrite: bool):
    """build_pipeline_components for GeoMAD on the test tile."""
    return build_pipeline_components(
        TILE,
        "2025",
        "0-0-1",
        bucket,
        "dep",
        "geomad",
        source_coop_prefix,
        overwrite=overwrite,
        collection_url_root="https://example.com/collections",
        sensor="ls",
    )


@pytest.mark.parametrize(
    "bucket,source_coop_prefix,url",
    [
        (
            "us-west-2.opendata.source.coop",
            "auspatious/geomad-sids",
            f"https://data.source.coop/auspatious/geomad-sids/{STAC_KEY}",
        ),
        # Path-style URLs use the session's region.
        (
            "dep-public-staging",
            None,
            f"https://s3.us-west-2.amazonaws.com/dep-public-staging/{STAC_KEY}",
        ),
    ],
)
def test_build_pipeline_components_item_url(bucket, source_coop_prefix, url):
    """STAC items link to the bucket's public URL, and name its host as a provider."""
    with patch("ldn.pipeline.object_exists", return_value=False):
        itempath, stac_creator, _ = _build(bucket, source_coop_prefix, overwrite=False)
    assert itempath.stac_path(TILE, absolute=True) == url
    # Passed to dep-tools' get_stac_item, which sets them on the item.
    hosts = [p["name"] for p in stac_creator._kwargs["providers"] if "host" in p["roles"]]
    assert hosts == ["Source Cooperative" if source_coop_prefix else "Digital Earth Pacific"]


def test_build_pipeline_components_requires_provenance(monkeypatch):
    """Runs raise without the image provenance, so no STAC item is written without it."""
    monkeypatch.delenv("COMMIT")
    with pytest.raises(LdnError, match="COMMIT not set"):
        _build("dep-public-staging", None, overwrite=True)


@pytest.mark.parametrize("exists,overwrite,skipped", [(True, False, True), (True, True, False), (False, False, False)])
def test_build_pipeline_components_skips_existing_unless_overwrite(exists, overwrite, skipped):
    """None (skip) only when the STAC item exists and overwrite is off."""
    with patch("ldn.pipeline.object_exists", return_value=exists) as object_exists:
        result = _build("dep-public-staging", None, overwrite)
    assert (result is None) == skipped
    if not overwrite:
        object_exists.assert_called_once_with("dep-public-staging", STAC_KEY)


def test_aws_stac_task_run():
    """Outputs are written, then a STAC item from only the used items and the writer's file info, with links, dataset
    metadata and a thumbnail."""
    items = ItemCollection([Item(f"item_{year}", None, None, datetime(year, 6, 30), {}) for year in (2019, 2020, 2021)])
    output = xr.Dataset({"red": xr.DataArray([[1]])})
    created: list[tuple] = []
    written: list[Item] = []

    def create_item(data, item_id, source_items, file_info, raster_info, sample_cog_bytes):
        """Record what the STAC creator was given."""
        created.append((data, item_id, [item.id for item in source_items], file_info))
        return Item("out", None, None, datetime(2020, 6, 30), {})

    stac_writer = SimpleNamespace(write=lambda item, item_id: written.append(item))
    thumbnails = []

    def write_thumbnail(data, itempath, item_id):
        """Record the thumbnail data."""
        thumbnails.append(data)
        return Asset("thumbnail.png")

    with patch("ldn.pipeline.AwsStacWriter", return_value=stac_writer):
        task = AwsStacTask(
            itempath=PrefixedS3ItemPath(
                prefix="dep",
                bucket="b",
                sensor="ls",
                dataset_id="lulc",
                version="1",
                time="2020",
                full_path_prefix="https://example.com",
            ),
            id=TILE,
            area=_non_am_geobox(),
            searcher=SimpleNamespace(search=lambda area: items),
            loader=SimpleNamespace(load=lambda items, area: xr.Dataset(coords={"time": [0]})),
            processor=SimpleNamespace(process=lambda data: output),
            writer=SimpleNamespace(
                write=lambda data, item_id: ["red.tif"],
                file_info={"red": {"file:size": 1}},
                raster_info={},
                sample_cog_bytes=None,
            ),
            stac_creator=SimpleNamespace(process=create_item),
            update_item=lambda item: item.properties.update(updated=True),
            used_items=lambda items: [item for item in items if item.datetime.year != 2021],
            thumbnail=lambda data: data["red"],
        )

    with patch("ldn.pipeline.write_thumbnail", write_thumbnail):
        assert task.run() == ["red.tif"]
    assert created == [(output, TILE, ["item_2019", "item_2020"], {"red": {"file:size": 1}})]
    assert [thumbnail.identical(output["red"]) for thumbnail in thumbnails] == [True]
    [item] = written
    assert item.get_single_link("related").href == visualisation_link().href
    assert item.properties["updated"]
    assert item.assets["thumbnail"].href == "thumbnail.png"


@pytest.mark.parametrize(
    "error,exit_code",
    [(EmptyCollectionError(), EXIT_SKIP), (SkipTask("few scenes"), EXIT_SKIP), (KilledWorker("k", None, 3), EXIT_OOM)],
)
def test_run_task_exit_codes(error, exit_code):
    """Skips and killed workers exit with the codes the workflows act on."""

    def fail():
        """Raise the error the task would."""
        raise error

    with patch("ldn.pipeline.DaskClient"), pytest.raises(SystemExit) as exit:
        run_task(SimpleNamespace(run=fail), 1, 1, "1GB")
    assert exit.value.code == exit_code


def test_run_task_raises_other_errors():
    """Other errors aren't caught, so they exit 1 with their traceback."""

    def fail():
        """Raise an unexpected error."""
        raise ValueError("bad")

    with patch("ldn.pipeline.DaskClient"), pytest.raises(ValueError, match="bad"):
        run_task(SimpleNamespace(run=fail), 1, 1, "1GB")


@pytest.mark.parametrize(
    "decimated,integration_test,shape", [(False, False, (3200, 3200)), (True, False, (320, 320)), (False, True, (5, 5))]
)
def test_task_geobox(decimated, integration_test, shape):
    """The full tile, 10 times coarser when decimated, or a 5 x 5 corner for integration tests."""
    assert task_geobox("pacific", (66, 22), decimated, integration_test).shape == shape
