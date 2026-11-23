"""Country mosaics: a dataset's tiles for one country and year, clipped to the buffered country, as COGs."""

import json
import logging
from datetime import UTC, datetime
from typing import Literal

import antimeridian
import obstore
from dask.distributed import Client as DaskClient
from dep_tools.aws import object_exists, s3_store
from dep_tools.grids import COUNTRIES_AND_CODES as DEP_COUNTRIES_AND_CODES
from dep_tools.namers import GenericItemPath
from dep_tools.stac_utils import PROCESSING_SCHEMA
from odc.geo.cog import save_cog_with_dask
from odc.geo.geobox import GeoBox
from odc.geo.geom import Geometry
from odc.geo.xr import rasterize
from odc.stac import load as stac_load
from pystac import Asset, Item, Link, MediaType
from pystac.extensions.projection import ProjectionExtension
from rustac import search_sync

from ldn.grids import get_gridspec
from ldn.stac import stac_providers, visualisation_link
from ldn.training_data import get_buffered_country
from ldn.utils import (
    ALL_COUNTRIES,
    BUCKET_REGION,
    GEOMAD_BANDS,
    GEOMAD_DATASET_ID,
    WGS84,
    LdnError,
    collection_id,
    collection_key,
    get_analysis_epsg,
    get_public_url_base,
    index_key,
    is_bucket_source_coop,
    owner_for_region,
)

logger = logging.getLogger(__name__)

MOSAIC_BANDS = {"geomad": GEOMAD_BANDS, "lulc": ["classification"]}
# Resampling when reading at a lower resolution and making overviews. Classes can't be averaged.
MOSAIC_RESAMPLING = {"geomad": "average", "lulc": "mode"}
RGB_BANDS = ["red", "green", "blue"]


def country_region(country: str) -> Literal["pacific", "non-pacific"]:
    """Return the grid region of a country.

    Args:
        country: ISO 3166-1 alpha-3 country code, e.g. 'FJI'.

    Raises:
        LdnError: If the country is not in the project.
    """
    if country not in ALL_COUNTRIES.values():
        raise LdnError(f"Unknown country code '{country}'. See 'ldn grid list-countries' for valid codes.")
    return "pacific" if country in DEP_COUNTRIES_AND_CODES.values() else "non-pacific"


def buffered_country(country: str, region: Literal["pacific", "non-pacific"]) -> Geometry:
    """Return a country's GADM outline in WGS84, buffered the same as the training data, split at the antimeridian."""
    countries = {name: code for name, code in ALL_COUNTRIES.items() if code == country}
    return Geometry(get_buffered_country(countries, get_analysis_epsg(region)).union_all(), crs=WGS84)


def mosaic_key_stem(
    country: str, year: str, dataset: Literal["geomad", "lulc"], version: str, bucket: str, sensor: str
) -> str:
    """Return the S3 key of a country mosaic without its asset suffix, next to the dataset version's index.

    e.g. dep_ls_geomad/0-3-0/mosaic/2020/dep_ls_geomad_FJI_2020
         auspatious/lulc-sids/ls_lulc/0-3-0/mosaic/2020/ls_lulc_FJI_2020   (Source.Coop)
    """
    name = f"{collection_id(bucket, sensor, dataset)}_{country}_{year}"
    return collection_key(bucket, sensor, dataset, f"{version}/mosaic/{year}/{name}")


def mosaic_stac_item(
    stem: str,
    geobox: GeoBox,
    footprint: Geometry,
    assets: list[str],
    input_items: list[Item],
    dataset: Literal["geomad", "lulc"],
    bucket: str,
) -> Item:
    """Build the STAC item of a country mosaic.

    Args:
        stem: S3 key of the mosaic without its asset suffix, from mosaic_key_stem.
        geobox: Geobox the mosaic was written on.
        footprint: The buffered country in WGS84 the mosaic is clipped to, split at the antimeridian.
        assets: Asset names, e.g. band names and 'rgb'.
        input_items: The tile items the mosaic was made from. Their time properties are copied.
        dataset: Dataset ID, "geomad" or "lulc".
        bucket: S3 bucket the mosaic is in.

    Returns:
        STAC item with a public self href.
    """
    url = f"{get_public_url_base(bucket)}/{stem}"
    geometry = footprint.json
    bbox = antimeridian.bbox(geometry)
    # Parts either side of the antimeridian that don't touch it give a near-global bbox, see
    # https://github.com/gadomski/antimeridian/issues/134. No country is over 180 degrees wide.
    if bbox[2] - bbox[0] > 180:
        bbox = antimeridian.bbox(geometry, force_over_antimeridian=True)
    item = Item(
        id=stem.rsplit("/", 1)[1],
        geometry=geometry,
        bbox=list(bbox),
        datetime=input_items[0].datetime,
        properties={k: v for k, v in input_items[0].properties.items() if k in ("start_datetime", "end_datetime")},
        assets={
            name: Asset(f"{url}_{name}.tif", media_type=MediaType.COG, roles=["visual" if name == "rgb" else "data"])
            for name in assets
        },
    )
    proj = ProjectionExtension.ext(item, add_if_missing=True)
    proj.epsg = geobox.crs.epsg
    proj.shape = list(geobox.shape)
    proj.transform = list(geobox.affine)[:6]
    item.stac_extensions.append(PROCESSING_SCHEMA)
    item.properties["processing:datetime"] = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    item.properties["providers"] = [p.to_dict() for p in stac_providers(dataset, is_bucket_source_coop(bucket))]
    item.add_link(visualisation_link())
    item.add_links(
        [
            Link(rel="derived_from", target=href, media_type="application/geo+json")
            for i in input_items
            if (href := i.get_self_href())
        ]
    )
    item.set_self_href(f"{url}.stac-item.json")
    return item


def mosaic_cog(
    country: str,
    year: str,
    dataset: Literal["geomad", "lulc"],
    version: str,
    resolution: int,
    bucket: str,
    overwrite: bool,
    sensor: str,
) -> None:
    """Mosaic a dataset's tiles for one country and year, clipped to the buffered country, next to its index.

    Reads the tiles from the dataset version's STAC-Geoparquet index in the bucket. Writes one COG per band, an RGB
    COG for GeoMAD, and a STAC item. The STAC item is written last, so its existence means the mosaic is complete.

    Args:
        country: ISO 3166-1 alpha-3 country code, e.g. 'FJI'.
        year: Year to mosaic.
        dataset: Dataset to mosaic, "geomad" or "lulc".
        version: Version of the dataset, e.g. '0-3-0'.
        resolution: Output resolution in the grid CRS units (metres).
        bucket: S3 bucket to read from and write to.
        overwrite: Whether to overwrite an existing mosaic.
        sensor: Sensor name, e.g. 'ls'.
    """
    stem = mosaic_key_stem(country, year, dataset, version, bucket, sensor)
    stac_key = f"{stem}.stac-item.json"
    if not overwrite and object_exists(bucket, stac_key):
        logger.info(f"Mosaic exists at {stac_key} and overwrite is False, skipping.")
        return

    region = country_region(country)
    footprint = buffered_country(country, region)
    polygon = footprint.to_crs(get_gridspec(region).crs)
    # Same item IDs as the dataset writer.
    itempath = GenericItemPath(
        sensor=sensor, dataset_id=dataset, version=version, time=year, prefix=owner_for_region(region)
    )
    ids = [itempath.basename(tile) for tile, _ in get_gridspec(region).tiles_from_geopolygon(polygon)]
    url = f"{get_public_url_base(bucket)}/{index_key(bucket, sensor, dataset, version)}"
    items = [Item.from_dict(doc) for doc in search_sync(url, ids=ids)]
    if not items:
        raise LdnError(f"No {dataset} items found for {country} {year} in {url}")
    logger.info(f"Found {len(items)} of {len(ids)} {dataset} tiles for {country} {year} in {url}.")

    geobox = GeoBox.from_geopolygon(polygon, resolution=resolution)
    inside = rasterize(polygon, geobox).data
    resampling = MOSAIC_RESAMPLING[dataset]
    with DaskClient():
        # Items in a year share a datetime, so they load as one time step.
        data = stac_load(
            items,
            bands=MOSAIC_BANDS[dataset],
            geobox=geobox,
            chunks={"x": 2048, "y": 2048},
            resampling=resampling,
            fail_on_error=True,
        ).squeeze("time", drop=True)
        # Clip to the buffered country. where() promotes integers to float, so cast back.
        data = data.assign({b: v.where(inside, v.odc.nodata).astype(v.dtype) for b, v in data.data_vars.items()})
        arrays = {band: data[band] for band in MOSAIC_BANDS[dataset]}
        if dataset == GEOMAD_DATASET_ID:
            arrays["rgb"] = data[RGB_BANDS].to_dataarray("band").assign_attrs(nodata=data["red"].odc.nodata)
        for name, array in arrays.items():
            save_cog_with_dask(
                array, f"s3://{bucket}/{stem}_{name}.tif", blocksize=1024, overview_resampling=resampling
            ).compute()
            logger.info(f"Wrote {get_public_url_base(bucket)}/{stem}_{name}.tif")

    item = mosaic_stac_item(stem, geobox, footprint, list(arrays), items, dataset, bucket)
    store = s3_store(bucket, BUCKET_REGION, default_content_type="application/json")
    obstore.put(store, stac_key, json.dumps(item.to_dict(), indent=2).encode())
    logger.info(f"Wrote {item.get_self_href()}")
