# Based on https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
# These collections are for Source.Coop. DEP collections are defined here: https://github.com/digitalearthpacific/dep-stac/tree/main/dep_collections
# TODO: update https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
# TODO: create https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_lulc.py

# This module handles STAC collections for Source.Coop, not DEP.
# It also defines STAC items for LULC models.
# COG STAC Items are handled in raster.py because they are relevant there.

import json
import logging
from datetime import UTC, datetime
from importlib.metadata import distribution
from typing import Annotated, Literal

import typer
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

from ldn.aws import s3_client
from ldn.lulc import GAP_FILLED_NODATA
from ldn.raster import (
    MAD_BANDS,
    REFLECTANCE_BANDS,
    visualisation_link,
)
from ldn.typology import stac_classes
from ldn.utils import (
    GEOMAD_VERSION,
    LULC_NODATA,
    LULC_VERSION,
    MODEL_VERSION,
    SENSOR,
    LdnError,
    dataset_prefix,
    get_env_var,
    get_public_url_base,
    get_stac_geoparquet_key,
    is_bucket_source_coop,
    load_stac_geoparquet_features,
    model_url_root,
    source_coop_prefix,
    version_for_dataset,
)

stac_app = typer.Typer()
logger = logging.getLogger(__name__)

# TODO: Use pystac's processing extension (and validate items with it) once the extension is supported by pystac
# https://github.com/stac-extensions/processing
# https://github.com/stac-utils/pystac/pull/1589
# https://github.com/stac-utils/pystac/pull/1785
PROCESSING_EXTENSION = "https://stac-extensions.github.io/processing/v1.3.0/schema.json"
# v2 is for STAC 1.1, with eo:common_name on assets. pystac only knows v1.1.
EO_EXTENSION = "https://stac-extensions.github.io/eo/v2.0.0/schema.json"

# Installed packages used to make each dataset, whose versions are recorded in processing:software.
# TODO: Replace this https://github.com/auspatious/ldn-lulc/issues/178
PROCESSING_SOFTWARE = {
    "geomad": ["ldn", "dep-tools", "datacube-compute", "odc-stac", "odc-geo", "gdal", "numpy", "xarray"],
    "lulc": ["ldn", "dep-tools", "odc-stac", "odc-geo", "gdal", "numpy", "scipy", "xarray", "scikit-learn"],
}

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


def _installed_version(name: str) -> str:
    """Return the installed version of a package, with the commit appended if it was installed from git.

    Args:
        name: Installed package name.

    Returns:
        Version string, e.g. "2.5.2" or "0.5.4+fb8667b40bff46caf34193fe522b35f607020196".
    """
    dist = distribution(name)
    direct_url = json.loads(dist.read_text("direct_url.json") or "{}")
    commit = direct_url.get("vcs_info", {}).get("commit_id")
    return f"{dist.version}+{commit}" if commit else dist.version


def stac_providers(dataset: Literal["geomad", "lulc"]) -> list[Provider]:
    """STAC providers for a dataset's collection on Source Cooperative. Items don't repeat them.

    Auspatious processed the data on Digital Earth Pacific infrastructure. Its provider has the processing extension
    fields: the dataset's processing level and lineage, and the ldn and package versions installed when the collection
    is made, which should be the release that processed the data.

    Args:
        dataset: Dataset ID, "geomad" or "lulc".

    Returns:
        List of STAC Providers.
    """
    return [
        Provider(name="Digital Earth Pacific", roles=[ProviderRole.PROCESSOR], url="https://digitalearthpacific.org"),
        Provider(
            name="Source Cooperative",
            roles=[ProviderRole.HOST],
            url=f"https://source.coop/{source_coop_prefix(dataset)}",
        ),
        Provider(
            name="Auspatious",
            roles=[ProviderRole.PROCESSOR],
            url="https://auspatious.com",
            extra_fields={
                "processing:facility": "Digital Earth Pacific",
                **PROCESSING_LEVEL_LINEAGE[dataset],
                "processing:version": _installed_version("ldn"),
                "processing:software": {name: _installed_version(name) for name in PROCESSING_SOFTWARE[dataset]},
            },
        ),
        Provider(
            name="USGS",
            roles=[ProviderRole.PRODUCER, ProviderRole.PROCESSOR, ProviderRole.LICENSOR],
            url="https://www.usgs.gov/landsat-missions/landsat-collection-2-level-2-science-products",
        ),
        Provider(name="NASA", roles=[ProviderRole.PRODUCER, ProviderRole.LICENSOR], url="https://www.nasa.gov/"),
    ]


def _model_stac_item_id(version: str) -> str:
    return f"lulc_random_forest_model_{version}"


def model_item_filename(version: str) -> str:
    return f"{_model_stac_item_id(version)}.stac-item.json"


def _model_link(bucket: str, version: str) -> Link:
    """A derived_from link to the STAC item of a LULC model version.

    Args:
        bucket: S3 bucket the model is in.
        version: Model version, e.g. "0-2-2".

    Returns:
        A STAC Link.
    """
    return Link(
        rel="derived_from",
        target=f"{model_url_root(bucket, version)}/{model_item_filename(version)}",
        media_type=MediaType.JSON,
        title=f"LULC classification model {version}",
    )


def model_stac_item(model: RandomForestClassifier, bucket: str, version: str, metrics: dict) -> Item:
    """Build the STAC item for a LULC model version.

    The hyperparameters, classes and feature importances (which list the features in the model's input order) come
    from the model. The training and test details from the training notebook are item properties. The assets are the
    model and the test confusion matrix, next to the item at model_url_root(bucket, version). The Machine Learning Model
    (MLM) extension isn't used, see the README.

    Args:
        model: Fitted classifier.
        bucket: S3 bucket the model and its STAC item are written to.
        version: Model version, e.g. "0-2-2".
        metrics: Training and test details, e.g. test_report. Must have training_data_years.

    Returns:
        A STAC Item.
    """
    # NumPy numbers (e.g. from value_counts) aren't JSON serialisable, so convert them to Python numbers.
    metrics = json.loads(json.dumps(metrics, default=lambda x: x.item()))
    years = metrics["training_data_years"]
    url = model_url_root(bucket, version)

    item = Item(
        id=_model_stac_item_id(version),
        geometry=None,
        bbox=None,
        datetime=None,
        start_datetime=datetime(int(min(years)), 1, 1, tzinfo=UTC),
        end_datetime=datetime(int(max(years)), 12, 31, tzinfo=UTC),
        properties={
            "title": f"LULC classification model {version}",
            "description": "Random forest that classifies land use/land cover from annual Landsat GeoMAD, spectral "
            "indices, Copernicus DEM terrain and focal statistics.",
            "created": datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "hyperparameters": model.get_params(),
            # Class values, in the order of the predict_proba columns.
            "classes": model.classes_.tolist(),
            # Features (computed by ldn.raster.make_features) in the model's input order.
            "feature_importances": dict(zip(model.feature_names_in_, model.feature_importances_.tolist())),
            **metrics,
        },
        assets={
            "model": Asset(
                f"{url}/lulc_random_forest_model.joblib", "Model (joblib)", None, "application/octet-stream", ["data"]
            ),
            "confusion_matrix": Asset(
                f"{url}/confusion_matrix.png", "Test confusion matrix", None, MediaType.PNG, ["metadata"]
            ),
        },
    )
    item.set_self_href(f"{url}/{model_item_filename(version)}")
    return item


def _run_create_collection(dataset: Literal["geomad", "lulc"], extent: Extent) -> Collection:
    """Create a STAC Collection for the GeoMAD or LULC dataset on Source Cooperative, covering both regions.

    Args:
        dataset: Dataset ID, "geomad" or "lulc".
        extent: The spatial and temporal extent of the collection.

    Returns:
        Collection: A STAC Collection object.
    """

    def cog(title: str, description: str, data_type: str, nodata: int | str, **fields) -> ItemAssetDefinition:
        """Item asset definition for a single band COG, with its STAC 1.1 data type and nodata."""
        return ItemAssetDefinition(
            {
                "title": title,
                "description": description,
                "type": MediaType.COG,
                "roles": ["data"],
                "data_type": data_type,
                "nodata": nodata,
                **fields,
            }
        )

    if dataset == "geomad":
        mad_names = {"emad": "Euclidean", "smad": "Spectral", "bcmad": "Bray-Curtis"}
        title = "Landsat GeoMAD"
        description = "Landsat Geometric Median and Absolute Deviations (GeoMAD) over Small Island Developing States."
        keywords = ["GeoMAD"]
        extensions = [EO_EXTENSION]
        item_assets = {
            **{
                band: cog(
                    f"Geometric median {band}",
                    f"Geometric median of {band} surface reflectance.",
                    "uint16",
                    0,
                    **{"eo:common_name": band},
                )
                for band in REFLECTANCE_BANDS
            },
            **{
                band: cog(
                    f"{mad_names[band]} MAD",
                    f"{mad_names[band]} median absolute deviation across all bands.",
                    "float32",
                    "nan",
                )
                for band in MAD_BANDS
            },
            "count": cog("Clear count", "Count of clear observations.", "uint16", 0),
        }
    else:
        # Fields shared by every item (classes, asset titles and the model link) are only on the collection.
        classes = stac_classes(LULC_NODATA)
        title = "Landsat LULC"
        description = (
            "Annual land use/land cover (LULC) classification of Landsat GeoMAD over Small Island Developing States, "
            "with the probability of each class."
        )
        keywords = ["Land use", "Land cover", "LULC"]
        extensions = []
        item_assets = {
            "classification": cog(
                "Land use/land cover class", "Most probable class, nodata below the threshold.", "uint8", LULC_NODATA
            ),
            **{
                f"probability_{c.value}": cog(
                    f"Probability of {c.title} (%)", f"Model probability of {c.title}.", "uint8", LULC_NODATA
                )
                for c in classes
                if not c.nodata
            },
            "gap_filled": cog(
                "Gap filled year offset",
                "Years from the classified year that a pixel's GeoMAD was filled from (-1 = year before), 0 where not "
                "filled.",
                "int8",
                GAP_FILLED_NODATA,
            ),
        }

    collection = Collection(
        id=dataset_prefix(None, SENSOR, dataset),
        title=title,
        description=description,
        extent=extent,
        license="CC-BY-4.0",
        keywords=["Landsat", *keywords, "Small Island Developing States", "SIDS"],
        stac_extensions=[PROCESSING_EXTENSION, *extensions],
        providers=stac_providers(dataset),
        summaries=Summaries({"gsd": [30], "platform": ["landsat-5", "landsat-7", "landsat-8", "landsat-9"]}),
    )
    collection.item_assets = item_assets
    if dataset == "lulc":
        ClassificationExtension.ext(collection.item_assets["classification"], add_if_missing=True).classes = classes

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


@stac_app.command()
def create_collection(
    dataset: Annotated[Literal["geomad", "lulc"], typer.Option(help="Dataset name, e.g. 'geomad' or 'lulc'.")],
    bucket: Annotated[
        str | None,
        typer.Option(
            help="Source.Coop S3 bucket with the data and LULC model, to write the collection to. Defaults to $BUCKET."
        ),
    ] = None,
    geomad_version: Annotated[
        str, typer.Option(help="Version of the GeoMAD data to use for calculating extents, e.g. '0-0-1'.")
    ] = GEOMAD_VERSION,
    lulc_version: Annotated[
        str, typer.Option(help="Version of the LULC data to use for calculating extents, e.g. '0-0-1'.")
    ] = LULC_VERSION,
    model_version: Annotated[
        str, typer.Option(help="Version of the model the LULC data was classified with, linked from the collection.")
    ] = MODEL_VERSION,
):
    """Create and write the STAC collection JSON for a dataset on Source Cooperative, next to its STAC-Geoparquet.

    Digital Earth Pacific collections are in https://github.com/digitalearthpacific/dep-stac.
    """
    bucket = bucket or get_env_var("BUCKET")
    if not is_bucket_source_coop(bucket):
        raise LdnError(f"Collections are only made for Source.Coop, not bucket '{bucket}'.")

    version = version_for_dataset(dataset, geomad_version, lulc_version)
    parquet_key = get_stac_geoparquet_key(bucket, None, SENSOR, dataset, version)
    extent = calc_stac_extent(load_stac_geoparquet_features(bucket, parquet_key))
    collection = _run_create_collection(dataset, extent)

    # e.g. auspatious/geomad-sids/ls_geomad/collection.json
    key = f"{source_coop_prefix(dataset)}/{collection.id}/collection.json"
    collection.remove_links("root")
    collection.set_self_href(f"{get_public_url_base(bucket)}/{key}")
    collection.add_link(visualisation_link())
    if dataset == "lulc":
        collection.add_link(_model_link(bucket, model_version))
    collection.validate()

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(collection.to_dict(), indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Wrote collection to {collection.get_self_href()}")
