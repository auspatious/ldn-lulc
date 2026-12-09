"""STAC metadata for the GeoMAD and LULC items and collections, and the LULC model's item."""

import asyncio
import json
import logging
import re
from datetime import UTC
from datetime import datetime as dt
from typing import Literal

import numpy as np
import obstore
import xarray as xr
from dep_tools.aws import s3_store
from dep_tools.stac_geoparquet import PARQUET_MEDIA_TYPE, read_stac_items, write_stac_geoparquet
from dep_tools.stac_utils import PROCESSING_SCHEMA
from pystac import (
    Asset,
    Collection,
    Extent,
    Item,
    ItemAssetDefinition,
    ItemCollection,
    Link,
    MediaType,
    Provider,
    ProviderRole,
    SpatialExtent,
    Summaries,
    TemporalExtent,
)
from pystac.extensions.classification import ClassificationExtension
from shapely import box, unary_union
from sklearn.ensemble import RandomForestClassifier

from ldn.typology import classes_flipped, rgba_lookup, stac_classes
from ldn.utils import (
    BUCKET_REGION,
    LULC_DATASET_ID,
    LULC_NODATA,
    REFLECTANCE_BANDS,
    SENSOR,
    LdnError,
    build_prefix,
    collection_id,
    collection_key,
    get_pathstyle_url_base,
    get_public_url_base,
    index_key,
    is_bucket_source_coop,
    load_stac_geoparquet_features,
    model_key,
    owner_for_region,
    product_url,
    source_coop_collection,
    source_coop_prefix,
)

logger = logging.getLogger(__name__)

# Asset titles, set on each STAC item (AwsStacTask) and in its collection's item_assets.
ASSET_TITLES = {
    "geomad": {
        **{band: f"Geomedian {band}" for band in REFLECTANCE_BANDS},
        "emad": "Euclidean median absolute deviation",
        "smad": "Spectral median absolute deviation",
        "bcmad": "Bray-Curtis median absolute deviation",
        "count": "Count of clear observations",
    },
    "lulc": {
        "classification": "Land use/land cover class",
        **{
            f"probability_{v}": f"Probability of {label} (%)"
            for v, label in classes_flipped.items()
            if v != LULC_NODATA
        },
        "gap_filled": "Gap-fill source year offset",
    },
}


# Processing was done by Auspatious on Digital Earth Pacific infrastructure.
PROCESSING_FACILITY = "Digital Earth Pacific"


def visualisation_link() -> Link:
    """A link to the LDN LULC visualisation app, for STAC items and collections.

    Returns:
        A STAC Link.
    """
    return Link(
        rel="related", target="https://auspatious.github.io/ldn-lulc", media_type="text/html", title="Visualisation"
    )


# Processing level and lineage of each dataset, recorded on the Auspatious provider.
PROCESSING_LEVEL_LINEAGE = {
    "geomad": {
        "processing:level": "L3",
        "processing:lineage": "Annual geometric median and median absolute deviations of Landsat Collection 2 Level-2 "
        "surface reflectance",
    },
    "lulc": {
        "processing:level": "L4",
        "processing:lineage": "Random forest land use/land cover classification of annual Landsat GeoMAD, spectral "
        "indices and Copernicus DEM terrain, trained on the agreement of ESA WorldCover, ESA CCI and Impact "
        "Observatory land cover in 2020",
    },
}


def stac_providers(dataset: Literal["geomad", "lulc"], source_coop: bool) -> list[Provider]:
    """STAC providers for a dataset, shared by its collection and items so items describe themselves.

    Digital Earth Pacific is always a processor, and the host unless the data is on Source Cooperative. Auspatious
    is the processor on Digital Earth Pacific infrastructure, with the dataset's processing level and lineage.

    Args:
        dataset: Dataset ID, "geomad" or "lulc".
        source_coop: Whether the data is hosted on Source Cooperative.

    Returns:
        List of STAC Providers.
    """
    return [
        Provider(
            name="Digital Earth Pacific",
            roles=[ProviderRole.PROCESSOR] if source_coop else [ProviderRole.PROCESSOR, ProviderRole.HOST],
            url="https://digitalearthpacific.org",
        ),
        *(
            [
                Provider(
                    name="Source Cooperative",
                    roles=[ProviderRole.HOST],
                    url=f"https://source.coop/{source_coop_prefix(dataset)}",
                )
            ]
            if source_coop
            else []
        ),
        Provider(
            name="Auspatious",
            roles=[ProviderRole.PROCESSOR],
            url="https://auspatious.com",
            extra_fields={"processing:facility": PROCESSING_FACILITY, **PROCESSING_LEVEL_LINEAGE[dataset]},
        ),
        Provider(
            name="USGS",
            roles=[ProviderRole.PRODUCER, ProviderRole.PROCESSOR, ProviderRole.LICENSOR],
            url="https://www.usgs.gov/landsat-missions/landsat-collection-2-level-2-science-products",
        ),
        Provider(name="NASA", roles=[ProviderRole.PRODUCER, ProviderRole.LICENSOR], url="https://www.nasa.gov/"),
    ]


def set_asset_titles(item: Item) -> None:
    """Title a GeoMAD or LULC STAC item's assets from ASSET_TITLES, in place. Other assets keep their titles."""
    titles = ASSET_TITLES["geomad"] | ASSET_TITLES["lulc"]
    for name, asset in item.assets.items():
        asset.title = titles.get(name, asset.title)


def set_collection(item: Item, collection_id: str, href: str) -> None:
    """Set a STAC item's collection and its link, in place.

    dep-tools links each item to its prefix's collection in a STAC API (e.g. 'dep_ls_lulc'). This overrides it where the
    collection is elsewhere, e.g. Source.Coop's static file for both regions.
    """
    item.collection_id = collection_id
    item.remove_links("collection")
    item.add_link(Link("collection", href, media_type="application/json"))


def collection_href(bucket: str, sensor: str, dataset: Literal["geomad", "lulc"], url_root: str | None) -> str:
    """URL of the bucket's STAC collection of a dataset.

    Source.Coop's is a static file for both regions. DEP's is served by a STAC API (url_root, default the bucket).
    """
    if is_bucket_source_coop(bucket):
        return source_coop_collection(sensor, dataset)[1]
    return f"{product_url(bucket, dataset, url_root)}/collections/{collection_id(bucket, sensor, dataset)}"


def geomad_thumbnail(data: xr.Dataset) -> xr.DataArray:
    """True colour RGBA of a GeoMAD's geomedian, for its STAC item's thumbnail. Transparent where there's no data.

    Stretched from 7,500 to 12,000 (Landsat Collection 2 digital numbers), as in the README's map example.
    """
    rgb = np.stack([data[band].values for band in ("red", "green", "blue")])
    scaled = np.clip((rgb.astype("float32") - 7_500) / 4_500 * 255, 0, 255)
    alpha = np.where((rgb == 0).any(axis=0), 0, 255)
    return xr.DataArray(np.concatenate([scaled, alpha[None]]).astype("uint8"), dims=("band", "y", "x"))


def add_lulc_stac_metadata(item: Item, model_path: str, nodata_value: int) -> None:
    """Link the model's STAC item and describe the classification classes of a LULC STAC item, in place.

    Args:
        item: LULC STAC item.
        model_path: Path or URL to the model used for classification, e.g.
            ".../models/0-2-2/lulc_random_forest_model.joblib". Its STAC item is next to it (see model_stac_item).
        nodata_value: Integer nodata value of the classification band.
    """
    # Models are stored under models/{version}/, so the version is in the path. A local model has no public STAC item.
    version = re.search(r"/models/([^/]+)/", model_path)
    if model_path.startswith("https://") and version:
        item.add_link(
            Link(
                rel="derived_from",
                target=f"{model_path.rsplit('/', 1)[0]}/{model_item_id(version.group(1))}.stac-item.json",
                media_type=MediaType.JSON,
                title=f"LULC classification model {version.group(1)}",
            )
        )
    else:
        logger.warning(f"Not linking the model from the STAC item, because {model_path} has no public STAC item.")
    ClassificationExtension.ext(item.assets["classification"], add_if_missing=True).classes = stac_classes(nodata_value)


def lulc_thumbnail(data: xr.Dataset) -> xr.DataArray:
    """The classification in its class colours, for its STAC item's thumbnail. Transparent where there's no data."""
    rgba = rgba_lookup(LULC_NODATA)[data["classification"].values]
    return xr.DataArray(np.moveaxis(rgba, -1, 0), dims=("band", "y", "x"))


MODEL_NAME = "lulc_random_forest_model"


def model_item_id(version: str) -> str:
    """ID of a model version's STAC item, also its file name (with .stac-item.json)."""
    return f"{MODEL_NAME}_{version}"


def model_stac_item(model: RandomForestClassifier, bucket: str, version: str, metrics: dict) -> Item:
    """Build the STAC item for a LULC model version, next to the model in the bucket's LULC collection folder.

    It links to the bucket's LULC collection. The hyperparameters, classes and feature importances come from the model.
    The training and test details are item properties. The assets are the model and the test confusion matrix. The
    Machine Learning Model (MLM) extension isn't used, because it doesn't fit a random forest on derived features (see
    the README).

    Args:
        model: Fitted classifier.
        bucket: S3 bucket the model and its STAC item are written to.
        version: Model version, e.g. "0-2-2".
        metrics: Training and test details from the training notebook. Must have training_data_years.

    Returns:
        A STAC Item.
    """
    # NumPy numbers (e.g. from value_counts) aren't JSON serialisable, so convert them to Python numbers.
    metrics = json.loads(json.dumps(metrics, default=lambda x: x.item()))
    years = metrics["training_data_years"]
    base = get_public_url_base(bucket)
    item = Item(
        id=model_item_id(version),
        geometry=None,
        bbox=None,
        datetime=None,
        start_datetime=dt(int(min(years)), 1, 1, tzinfo=UTC),
        end_datetime=dt(int(max(years)), 12, 31, tzinfo=UTC),
        properties={
            "title": f"LULC classification model {version}",
            "description": "Random forest that classifies land use/land cover from annual Landsat GeoMAD, spectral "
            "indices, Copernicus DEM terrain and focal statistics.",
            "created": dt.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "hyperparameters": model.get_params(),
            # Class values, in the order of the predict_proba columns.
            "classes": model.classes_.tolist(),
            # Features (computed by ldn.features.make_features) in the model's input order.
            "feature_importances": dict(zip(model.feature_names_in_, model.feature_importances_.tolist(), strict=True)),
            **metrics,
        },
        assets={
            "model": Asset(
                f"{base}/{model_key(bucket, version, f'{MODEL_NAME}.joblib')}",
                "Model (joblib)",
                media_type="application/octet-stream",
                roles=["data"],
            ),
            "confusion_matrix": Asset(
                f"{base}/{model_key(bucket, version, 'confusion_matrix.png')}",
                "Test confusion matrix",
                media_type=MediaType.PNG,
                roles=["metadata"],
            ),
        },
    )
    item.set_self_href(f"{base}/{model_key(bucket, version, f'{model_item_id(version)}.stac-item.json')}")
    set_collection(
        item,
        collection_id(bucket, SENSOR, LULC_DATASET_ID),
        collection_href(bucket, SENSOR, LULC_DATASET_ID, None),
    )
    return item


# Based on https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
def build_collection(
    dataset: Literal["geomad", "lulc"], extent: Extent, collection_id: str, source_coop: bool
) -> Collection:
    """Create a STAC Collection for the GeoMAD or LULC dataset.

    Args:
        dataset: Which dataset, 'geomad' or 'lulc'.
        extent (Extent): The spatial and temporal extent of the collection.
        collection_id: The bucket's collection ID, e.g. 'ls_geomad' on Source.Coop (see ldn.utils.collection_id).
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
        id=collection_id,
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
        # Each item also describes its classes (see ldn.lulc.add_lulc_stac_metadata).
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


def write_collection(
    dataset: Literal["geomad", "lulc"],
    version: str,
    bucket: str,
    url_root: str | None,
    model_version: str,
    sensor: str,
) -> None:
    """Write the bucket's STAC collection JSON of a dataset, to its collection folder, from a version's index.

    It links to that index, and for LULC to the model's STAC item in the same bucket. On Source.Coop it's a static file
    for both regions. DEP's is served by a STAC API (url_root).

    Args:
        dataset: 'geomad' or 'lulc'.
        version: The dataset version whose index gives the extent.
        bucket: S3 bucket to read the index from and write the collection to.
        url_root: The STAC API's URL root, or None for the bucket's public URL.
        model_version: The model version the LULC data was classified with.
        sensor: Sensor name, e.g. 'ls'.
    """
    public_url = product_url(bucket, dataset, url_root)
    _is_source_coop = is_bucket_source_coop(bucket)
    _collection_id = collection_id(bucket, sensor, dataset)
    collection_url_root = f"{public_url}/collections/{_collection_id}"
    parquet_key = index_key(bucket, sensor, dataset, version)

    item_collection = load_stac_geoparquet_features(bucket, parquet_key)
    extent = calc_stac_extent(item_collection)
    collection = build_collection(dataset, extent, _collection_id, _is_source_coop)

    collection.remove_links("root")
    collection.remove_links("self")
    # Source.Coop's collection is the static file written here, which its items link to.
    collection.set_self_href(collection_href(bucket, sensor, dataset, url_root))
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

    store = s3_store(bucket, BUCKET_REGION, default_content_type="application/json")
    obstore.put(
        store,
        collection_key(bucket, sensor, dataset, "collection.json"),
        json.dumps(collection.to_dict(), indent=2).encode(),
    )

    if not _is_source_coop:
        print(f"Wrote collection to {collection_url_root}")
        # TODO: update https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
    else:
        print(f"Wrote collection to {collection.get_self_href()}")


def write_index(dataset: Literal["geomad", "lulc"], version: str, bucket: str, sensor: str) -> None:
    """Write a dataset version's STAC-Geoparquet index of every item in the bucket, to its collection folder.

    Streams the items of each region's folder (e.g. 'dep_ls_geomad' and 'ci_ls_geomad') into one index (e.g.
    'ls_geomad' on Source.Coop, 'dep_ls_geomad' in DEP's buckets). Item IDs start with their region's prefix, so they
    can't collide.

    Args:
        dataset: 'geomad' or 'lulc'.
        version: The dataset version to index.
        bucket: S3 bucket to read the STAC items from and write the index to.
        sensor: Sensor name, e.g. 'ls'.
    """
    regions: list[Literal["pacific", "non-pacific"]] = ["pacific", "non-pacific"]
    prefixes_to_index = [build_prefix(bucket, owner_for_region(r), sensor, dataset, version) for r in regions]
    parquet_key = index_key(bucket, sensor, dataset, version)
    logger.info(f"{len(prefixes_to_index)} prefixes to index: {prefixes_to_index}")

    store = s3_store(bucket, BUCKET_REGION, default_content_type=PARQUET_MEDIA_TYPE)
    counts: dict[str, int] = {}

    async def batches():
        """Yield the STAC items under each prefix in batches, counting them."""
        for prefix in prefixes_to_index:
            counts[prefix] = 0
            # With a trailing slash, so e.g. version '0-2-1' doesn't also list '0-2-10'.
            async for batch in read_stac_items(store, f"{prefix}/"):
                counts[prefix] += len(batch)
                yield batch
            logger.info(f"Found {counts[prefix]} STAC items for prefix '{prefix}'.")
            if not counts[prefix]:
                logger.warning(f"No STAC items found for '{prefix}', skipping.")
        # Raising stops the write before it finishes, so no empty index is written.
        if not any(counts.values()):
            raise LdnError("No STAC items found under any prefix, cannot build index.")

    # Streamed: items are read concurrently and written as they arrive.
    url = f"{get_pathstyle_url_base(bucket)}/{parquet_key}"
    logger.info(f"Writing STAC-Geoparquet to {url}")
    count = asyncio.run(write_stac_geoparquet(batches(), parquet_key, store))
    logger.info(f"Done. Wrote {count} items to {url}. Counts per prefix: {counts}")
