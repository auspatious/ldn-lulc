"""STAC metadata for the GeoMAD and LULC items and collections, and the LULC model's item."""

import json
import logging
import re
from datetime import UTC
from datetime import datetime as dt
from typing import Literal

import numpy as np
import xarray as xr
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

from ldn.raster import REFLECTANCE_BANDS
from ldn.typology import classes_flipped, rgba_lookup, stac_classes
from ldn.utils import LULC_NODATA, get_public_url_base, model_key, source_coop_prefix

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

    The hyperparameters, classes and feature importances come from the model. The training and test details are item
    properties. The assets are the model and the test confusion matrix. The Machine Learning Model (MLM) extension isn't
    used, because it doesn't fit a random forest on derived features (see the README).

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
            # Features (computed by ldn.raster.make_features) in the model's input order.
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
    return item


def build_collection(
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
