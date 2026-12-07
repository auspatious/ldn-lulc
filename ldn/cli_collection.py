# Based on https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
import json
import logging
from typing import Annotated, Literal

import typer
from pystac import (
    Collection,
    Extent,
    ItemAssetDefinition,
    ItemCollection,
    Link,
    MediaType,
    SpatialExtent,
    Summaries,
    TemporalExtent,
)
from pystac.extensions.classification import ClassificationExtension
from shapely import box, unary_union

from ldn.aws import s3_client
from ldn.raster import MAD_BANDS, PROCESSING_EXTENSION, REFLECTANCE_BANDS, stac_providers, visualisation_link
from ldn.typology import classes_flipped, stac_classes
from ldn.utils import (
    GEOMAD_VERSION,
    LULC_NODATA,
    LULC_VERSION,
    SENSOR,
    LdnError,
    dataset_prefix,
    get_public_url_base,
    get_stac_geoparquet_key,
    is_bucket_source_coop,
    load_stac_geoparquet_features,
    source_coop_prefix,
    version_for_dataset,
)

collection_app = typer.Typer()
logger = logging.getLogger(__name__)


def _run_create_collection(
    dataset: Literal["geomad", "lulc"], extent: Extent, single_region: bool, source_coop: bool
) -> Collection:
    """Create a STAC Collection for the GeoMAD or LULC dataset.

    Args:
        dataset: Which dataset, 'geomad' or 'lulc'.
        extent (Extent): The spatial and temporal extent of the collection.
        single_region (bool): Whether the collection is for a single region (changes path/id).
        source_coop (bool): Whether the data is hosted on Source Cooperative, otherwise Digital Earth Pacific hosts it.
            Digital Earth Pacific is always a processor.

    Returns:
        Collection: A STAC Collection object.
    """
    collection_id = f"dep_ls_{dataset}" if single_region else f"ls_{dataset}"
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
            providers=stac_providers(dataset, source_coop),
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

    collection = Collection(
        id=collection_id,
        description="Annual land use/land cover classification of Landsat GeoMAD over Small Island Developing States, "
        "with the probability of each class.",
        title="Landsat Land Use/Land Cover",
        extent=extent,
        license="CC-BY-4.0",
        keywords=["Landsat", "Land use", "Land cover", "Small Island Developing States"],
        stac_extensions=[PROCESSING_EXTENSION, ClassificationExtension.get_schema_uri()],
        providers=stac_providers(dataset, source_coop),
        summaries=Summaries({"gsd": [30], "platform": ["landsat-5", "landsat-7", "landsat-8", "landsat-9"]}),
    )
    # Each item also describes its classes and asset titles (see ldn.lulc._add_lulc_stac_metadata), so it doesn't need
    # the collection.
    collection.item_assets = {
        "classification": ItemAssetDefinition.create(
            title="Land use/land cover class",
            description=None,
            media_type=MediaType.COG,
            roles=["data"],
            extra_fields={"classification:classes": [c.to_dict() for c in stac_classes(LULC_NODATA)]},
        ),
        **{
            f"probability_{value}": ItemAssetDefinition.create(
                title=f"Probability of {label} (%)", description=None, media_type=MediaType.COG, roles=["data"]
            )
            for value, label in classes_flipped.items()
            if value != LULC_NODATA
        },
    }
    return collection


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
    single_region: Annotated[
        bool, typer.Option(help="Whether to create a single-region collection (e.g. for Pacific only).")
    ],
    bucket: Annotated[str, typer.Option(help="S3 bucket to read the data from and write the collection JSON to.")],
    url_root: Annotated[
        str | None,
        typer.Option(
            help="Optional URL root e.g. for a STAC API.",
        ),
    ] = None,
    sensor: Annotated[str, typer.Option(help="Sensor name, e.g. 'ls' for Landsat.")] = SENSOR,
    geomad_version: Annotated[
        str, typer.Option(help="Version of the GeoMAD data to use for calculating extents, e.g. '0-0-1'.")
    ] = GEOMAD_VERSION,
    lulc_version: Annotated[
        str, typer.Option(help="Version of the LULC data to use for calculating extents, e.g. '0-0-1'.")
    ] = LULC_VERSION,
    product_owner: Annotated[
        str | None,
        typer.Option(
            help="Must be set if single_region.",
        ),
    ] = None,
    has_stac_api: Annotated[
        bool, typer.Option(help="Whether the collection will be served via a STAC API (default: False).")
    ] = False,
):
    """Create and write a STAC collection JSON for the specified dataset."""

    if single_region and not product_owner:
        raise LdnError("product_owner must be provided when single_region is True.")

    version = version_for_dataset(dataset, geomad_version, lulc_version)

    public_url = url_root or get_public_url_base(bucket)
    _is_source_coop = is_bucket_source_coop(bucket)
    if _is_source_coop:
        public_url = f"{public_url}/{source_coop_prefix(dataset)}"
    _dataset_prefix = dataset_prefix(product_owner, sensor, dataset)
    collection_url_root = f"{public_url}/collections/{_dataset_prefix}"

    parquet_key = get_stac_geoparquet_key(bucket, product_owner, sensor, dataset, version)

    item_collection = load_stac_geoparquet_features(bucket, parquet_key)
    extent = calc_stac_extent(item_collection)
    collection = _run_create_collection(dataset, extent, single_region, _is_source_coop)

    collection.remove_links("root")
    collection.remove_links("self")
    collection.set_self_href(f"{collection_url_root}")
    collection.add_link(visualisation_link())
    if has_stac_api:
        collection.add_link(Link(rel="root", target=public_url, media_type="application/json"))
        collection.add_link(Link(rel="items", target=f"{collection_url_root}/items", media_type="application/geo+json"))

    collection.validate()

    if _is_source_coop:
        _dataset_prefix = f"{_dataset_prefix}/{source_coop_prefix(dataset)}"
    key = f"{_dataset_prefix}/collection.json"

    collection_dict = collection.to_dict()

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(collection_dict, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

    if has_stac_api:
        print(f"Wrote collection to {collection_url_root}")
        # Writes: https://dep-public-staging.s3.us-west-2.amazonaws.com/dep_ls_geomad/collection.json
        # TODO: update https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
    else:
        print(f"Wrote collection to {public_url}/{key}")
