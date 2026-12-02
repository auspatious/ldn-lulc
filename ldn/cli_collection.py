# Based on https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
import json
import logging
from typing import Annotated, Literal

import typer
from pystac import (
    Collection,
    Extent,
    ItemCollection,
    SpatialExtent,
    Summaries,
    TemporalExtent,
)
from shapely import box, unary_union

from ldn.aws import s3_client
from ldn.raster import MAD_BANDS, PROCESSING_EXTENSION, REFLECTANCE_BANDS, stac_providers, visualisation_link
from ldn.utils import (
    GEOMAD_VERSION,
    LULC_VERSION,
    SENSOR,
    SOURCE_COOP_BUCKET,
    LdnError,
    collection_id,
    get_public_url_base,
    get_stac_geoparquet_key,
    is_bucket_source_coop,
    load_stac_geoparquet_features,
    product_key,
    source_coop_prefix,
    version_for_dataset,
)

collection_app = typer.Typer()
logger = logging.getLogger(__name__)


def _run_create_collection(dataset: Literal["geomad", "lulc"], extent: Extent, collection_id: str) -> Collection:
    """Create a STAC Collection for the GeoMAD or LULC dataset, hosted on Source.Coop.

    Args:
        extent (Extent): The spatial and temporal extent of the collection.
        collection_id (str): The collection ID, e.g. 'ls_geomad'.

    Returns:
        Collection: A STAC Collection object.
    """
    if dataset == "geomad":
        mad_names = {"emad": "Euclidean", "smad": "Spectral", "bcmad": "Bray-curtis"}

        return Collection(
            id=collection_id,
            description="Landsat Geometric Median and Absolute Deviations (GeoMAD) over the Pacific.",
            title="Landsat GeoMAD",
            extent=extent,
            license="CC-BY-4.0",
            keywords=["Landsat", "GeoMAD", "Pacific"],
            stac_extensions=[PROCESSING_EXTENSION],
            providers=stac_providers(dataset, source_coop=True),
            summaries=Summaries(
                {
                    "gsd": [30],
                    "eo:bands": [
                        {
                            "name": band,
                            "common_name": band,
                            "description": f"Median for {band} band",
                            "min": 0,
                            "max": 36_000,
                            "nodata": 0,
                        }
                        for band in REFLECTANCE_BANDS
                    ]
                    + [
                        {
                            "name": band,
                            "common_name": f"{mad_names[band]} MAD",
                            "description": f"{mad_names[band]} median absolute deviations across all bands",
                            "min": 0,
                            "max": 36_000,
                            "nodata": 0,
                        }
                        for band in MAD_BANDS
                    ]
                    + [
                        {
                            "name": "count",
                            "common_name": "Count clear",
                            "description": "Count of clear observations",
                            "min": 0,
                            "max": 9999,
                            "nodata": 9999,
                        }
                    ],
                    "platform": ["landsat-5", "landsat-7", "landsat-8", "landsat-9"],
                },
            ),
        )
    else:
        # TODO: Make a collection for LULC.
        # TODO: Add classification and processing STAC extensions for LULC.
        # TODO: Fields shared by every item (e.g. providers, classification:classes, the model link) could move to the
        # collection (item_assets for asset fields) instead of being repeated in each item, if items don't need to
        # describe themselves without a collection.
        raise NotImplementedError(f"Collection for dataset '{dataset}' is not implemented yet.")


def calc_stac_extent(item_collection: ItemCollection) -> Extent:
    """Calculate spatial and temporal extents for the collection."""
    all_boxes = [box(*item.bbox) for item in item_collection if item.bbox is not None]
    total_bounds = unary_union(all_boxes).bounds  # (minx, miny, maxx, maxy)
    spatial_extent = SpatialExtent(bboxes=[list(total_bounds)])

    datetimes = []
    for item in item_collection:
        if item.datetime:
            datetimes.append(item.datetime)
        md = item.common_metadata
        if md.start_datetime:
            datetimes.append(md.start_datetime)
        if md.end_datetime:
            datetimes.append(md.end_datetime)

    temporal_extent = TemporalExtent(intervals=[[min(datetimes), max(datetimes)]])

    return Extent(spatial_extent, temporal_extent)


@collection_app.command()
def create_collection(
    dataset: Annotated[Literal["geomad", "lulc"], typer.Option(help="Dataset name, e.g. 'geomad' or 'lulc'.")],
    bucket: Annotated[
        str, typer.Option(help="Source.Coop bucket to read the data from and write the collection JSON to.")
    ] = SOURCE_COOP_BUCKET,
    sensor: Annotated[str, typer.Option(help="Sensor name, e.g. 'ls' for Landsat.")] = SENSOR,
    geomad_version: Annotated[
        str, typer.Option(help="Version of the GeoMAD data to use for calculating extents, e.g. '0-0-1'.")
    ] = GEOMAD_VERSION,
    lulc_version: Annotated[
        str, typer.Option(help="Version of the LULC data to use for calculating extents, e.g. '0-0-1'.")
    ] = LULC_VERSION,
):
    """Create and write the Source.Coop STAC collection JSON for a dataset (e.g. 'ls_geomad', for both regions), next
    to its STAC-Geoparquet index.

    Collections in DEP's buckets are managed by dep-stac (https://github.com/digitalearthpacific/dep-stac).
    """
    if not is_bucket_source_coop(bucket):
        raise LdnError(
            f"Collections in DEP's buckets ({bucket}) are managed by dep-stac: "
            "https://github.com/digitalearthpacific/dep-stac"
        )
    version = version_for_dataset(dataset, geomad_version, lulc_version)

    _collection_id = collection_id(bucket, sensor, dataset)
    collection_url_root = f"{get_public_url_base(bucket)}/{source_coop_prefix(dataset)}/collections/{_collection_id}"

    parquet_key = get_stac_geoparquet_key(bucket, sensor, dataset, version)

    item_collection = load_stac_geoparquet_features(bucket, parquet_key)
    extent = calc_stac_extent(item_collection)
    collection = _run_create_collection(dataset, extent, _collection_id)

    collection.remove_links("root")
    collection.remove_links("self")
    collection.set_self_href(f"{collection_url_root}")
    collection.add_link(visualisation_link())

    collection.validate()

    key = product_key(bucket, dataset, f"{_collection_id}/collection.json")

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(collection.to_dict(), indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Wrote collection to {get_public_url_base(bucket)}/{key}")
