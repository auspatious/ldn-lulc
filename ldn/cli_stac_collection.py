# Based on https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
import json
import logging
from typing import Annotated, Literal

import typer
from dep_tools.stac_utils import PROCESSING_SCHEMA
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
from ldn.lulc import model_item_id
from ldn.raster import ASSET_TITLES, stac_providers, visualisation_link
from ldn.typology import stac_classes
from ldn.utils import (
    GEOMAD_VERSION,
    LULC_NODATA,
    LULC_VERSION,
    MODEL_VERSION,
    SENSOR,
    LdnError,
    dataset_prefix,
    get_public_url_base,
    get_stac_geoparquet_key,
    is_bucket_source_coop,
    load_stac_geoparquet_features,
    model_key,
    source_coop_collection,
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
    if dataset == "geomad":
        title = "Landsat GeoMAD"
        description = "Landsat Geometric Median and Absolute Deviations (GeoMAD) over the Pacific."
        keywords = ["GeoMAD", "Pacific"]
        extensions = []
    else:
        title = "Landsat Land Use/Land Cover"
        description = (
            "Annual land use/land cover classification of Landsat GeoMAD over Small Island Developing States, "
            "with the probability of each class."
        )
        keywords = ["Land use", "Land cover", "Small Island Developing States"]
        extensions = [ClassificationExtension.get_schema_uri()]

    collection = Collection(
        id=f"dep_ls_{dataset}" if single_region else f"ls_{dataset}",
        description=description,
        title=title,
        extent=extent,
        license="CC-BY-4.0",
        keywords=["Landsat", *keywords],
        stac_extensions=[PROCESSING_SCHEMA, *extensions],
        providers=stac_providers(dataset, source_coop),
        summaries=Summaries({"gsd": [30], "platform": ["landsat-5", "landsat-7", "landsat-8", "landsat-9"]}),
    )
    collection.item_assets = {
        name: ItemAssetDefinition.create(title=title, description=None, media_type=MediaType.COG, roles=["data"])
        for name, title in ASSET_TITLES[dataset].items()
    }
    if dataset == "lulc":
        # Each item also describes its classes (see ldn.lulc._add_lulc_stac_metadata).
        ClassificationExtension.ext(collection.item_assets["classification"]).classes = stac_classes(LULC_NODATA)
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
    model_version: Annotated[
        str, typer.Option(help="Version of the model the LULC data was classified with, linked from the collection.")
    ] = MODEL_VERSION,
    product_owner: Annotated[
        str | None,
        typer.Option(
            help="Must be set if single_region.",
        ),
    ] = None,
):
    """Create and write a STAC collection JSON for the specified dataset.

    It links to the STAC-Geoparquet index of the version it was made from, and for LULC to the model's STAC item in the
    same bucket.
    """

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

    key = f"{_dataset_prefix}/collection.json"
    if _is_source_coop:
        key = f"{source_coop_prefix(dataset)}/{key}"

    collection.remove_links("root")
    collection.remove_links("self")
    # Source.Coop's collection is the static file written here, which its items link to.
    collection.set_self_href(source_coop_collection(sensor, dataset)[1] if _is_source_coop else collection_url_root)
    collection.add_link(visualisation_link())
    collection.add_link(
        Link(
            rel="items",
            target=f"{get_public_url_base(bucket)}/{parquet_key}",
            media_type="application/vnd.apache.parquet",
            title=f"STAC-Geoparquet index ({version})",
        )
    )
    if dataset == "lulc":
        collection.add_link(
            Link(
                rel="derived_from",
                target=f"{get_public_url_base(bucket)}/"
                f"{model_key(bucket, model_version, f'{model_item_id(model_version)}.stac-item.json')}",
                media_type=MediaType.JSON,
                title=f"LULC classification model {model_version}",
            )
        )
    # DEP serves its collections from a STAC API. Source.Coop's is a static file.
    if not _is_source_coop:
        collection.add_link(Link(rel="root", target=public_url, media_type="application/json"))
        collection.add_link(Link(rel="items", target=f"{collection_url_root}/items", media_type="application/geo+json"))

    collection.validate()

    collection_dict = collection.to_dict()

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(collection_dict, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

    if not _is_source_coop:
        print(f"Wrote collection to {collection_url_root}")
        # Writes: https://dep-public-staging.s3.us-west-2.amazonaws.com/dep_ls_geomad/collection.json
        # TODO: update https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
    else:
        print(f"Wrote collection to {collection.get_self_href()}")
