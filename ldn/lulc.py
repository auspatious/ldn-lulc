import io
import json
import logging
import re
from datetime import UTC
from datetime import datetime as dt
from functools import partial
from typing import Annotated, Literal
from urllib.request import urlopen

import numpy as np
import pandas as pd
import typer
import xarray as xr
from dask.distributed import Client as DaskClient
from dep_tools.loaders import OdcLoader
from dep_tools.namers import GenericItemPath
from dep_tools.processors import Processor
from dep_tools.searchers import Searcher
from joblib import load as joblib_load
from odc.geo.geobox import GeoBox
from pystac import Asset, Item, ItemCollection, Link, MediaType
from pystac.extensions.classification import ClassificationExtension
from rustac import search_sync
from sklearn.ensemble import RandomForestClassifier

from ldn.aws import configure_s3_access_profile, s3_client
from ldn.grids import get_gridspec
from ldn.raster import (
    FOCAL_PAD,
    GEOMAD_BANDS,
    AwsStacTask,
    build_pipeline_components,
    crop_to_geobox,
    make_features,
    stac_providers,
)
from ldn.typology import stac_classes
from ldn.utils import (
    GEOMAD_DATASET_ID,
    GEOMAD_VERSION,
    LULC_DATASET_ID,
    LULC_NODATA,
    LULC_VERSION,
    MODEL_VERSION,
    SENSOR,
    SOURCE_COOP_PREFIX_LULC,
    LdnError,
    get_pathstyle_url_base,
    get_public_url_base,
    get_stac_geoparquet_key,
    is_bucket_source_coop,
    model_key,
    owner_for_region,
    parse_tile_id,
    source_coop_collection,
)

logger = logging.getLogger(__name__)


class GeomadSearcher(Searcher):
    """Search the GeoMAD STAC-Geoparquet index for a tile's item, its neighbours and other years, using rustac.

    Item IDs are built the same way as the GeoMAD writer's. The neighbours are needed for focal (regional) statistics:
    pixels along a tile's edges need the surrounding tiles' pixels to fill their windows (see FOCAL_PAD). The other
    years are needed for gap filling.
    """

    def __init__(
        self,
        geomad_bucket: str,
        region: Literal["pacific", "non-pacific"],
        geomad_product_owner: str | None,
        single_region: bool,
        sensor: str,
        geomad_version: str,
        year: str,
        tile_id_tuple: tuple[int, int],
        gap_fill_years: int,
    ):
        """Create a searcher for a GeoMAD tile and its neighbours.

        Neighbours are the grid tiles overlapping the tile geobox padded by FOCAL_PAD pixels, found in the grid's own
        CRS (no WGS84 or antimeridian handling). The same tiles are searched for gap_fill_years either side of year.

        Args:
            geomad_bucket: S3 bucket where the GeoMAD data is stored.
            region: Grid region, either "pacific" or "non-pacific".
            geomad_product_owner: Override the region-derived owner prefix of the GeoMAD.
            single_region: If True, search the owner's single region index (e.g. 'dep_ls_geomad'), otherwise the
                many-region index (e.g. 'ls_geomad').
            sensor: Sensor name (e.g. 'ls').
            geomad_version: GeoMAD version string (e.g. "0-3-0").
            year: Year string (e.g. "2020").
            tile_id_tuple: Grid tile index (x, y).
            gap_fill_years: Years either side of year to also search, 0 for none.
        """
        super().__init__()
        owner = owner_for_region(region, geomad_product_owner)
        key = get_stac_geoparquet_key(
            geomad_bucket, owner if single_region else None, sensor, GEOMAD_DATASET_ID, geomad_version
        )
        self._url = f"{get_pathstyle_url_base(geomad_bucket)}/{key}"
        grid = get_gridspec(region)
        padded_geobox = grid.tile_geobox(tile_id_tuple).pad(FOCAL_PAD)
        tiles = [tile for tile, _ in grid.tiles(padded_geobox.boundingbox)]
        years = range(int(year) - gap_fill_years, int(year) + gap_fill_years + 1)
        # Same ID construction as the GeoMAD writer (itempath.basename), without its bucket region lookup.
        ids = {
            (tile, str(y)): GenericItemPath(
                sensor=sensor, dataset_id=GEOMAD_DATASET_ID, version=geomad_version, time=str(y), prefix=owner
            ).basename(tile)
            for tile in tiles
            for y in years
        }
        self._item_id = ids.pop((tile_id_tuple, year))
        self._other_ids = list(ids.values())

    def search(self, area: GeoBox | None = None) -> ItemCollection:
        """Search for the tile's item and any other items.

        Args:
            area: Unused, because the item IDs already identify the tiles. Accepted so this matches the dep_tools
                Searcher interface that AwsStacTask calls with the tile area.

        Returns:
            A pystac ItemCollection with the tile's item first, then the other items found. Missing ones (e.g. open
            ocean) are skipped.

        Raises:
            LdnError: If the tile's item is not found.
        """
        items = [Item.from_dict(doc) for doc in search_sync(self._url, ids=[self._item_id, *self._other_ids])]
        tile_items = [item for item in items if item.id == self._item_id]
        if not tile_items:
            raise LdnError(f"GeoMAD item {self._item_id} not found")

        return ItemCollection(tile_items + [item for item in items if item.id != self._item_id])


class PaddedOdcLoader(OdcLoader):
    """OdcLoader that loads the tile geobox padded by FOCAL_PAD pixels, so focal statistics are complete at edges."""

    def load(self, items: ItemCollection, areas: GeoBox) -> xr.Dataset:
        """Load items onto the padded geobox.

        Args:
            items: GeoMAD items for the tile and its neighbours.
            areas: Tile geobox (unpadded).

        Returns:
            Dataset on the tile geobox padded by FOCAL_PAD pixels.
        """
        return super().load(items, areas.pad(FOCAL_PAD))


def do_prediction(
    ds: xr.Dataset,
    model: RandomForestClassifier,
    probability_threshold: float,
    nodata_value: int,
) -> tuple[xr.DataArray, dict[str, xr.DataArray]]:
    """Run random forest prediction and extract per-class probabilities.

    scikit-learn predicts on a table with one row per pixel, so the features are flattened to a table and the
    probabilities reshaped back to the raster. Outputs are uint8 for storage, not for the random forest: class values
    and probabilities (0-100) fit in 0-255, so it keeps the COGs small, and nodata_value (e.g. 255) marks pixels
    without a prediction.

    Args:
        ds: Feature dataset with y/x spatial dimensions.
        model: Fitted scikit-learn classifier with predict_proba.
        probability_threshold: Confidence threshold (0-100) below which classification is set to nodata.
        nodata_value: Integer nodata value for output bands.

    Returns:
        A (classification, probabilities) tuple where classification is the highest probability class where that
        probability >= threshold (else nodata), and probabilities is a dict mapping "probability_{class value}"
        (e.g. "probability_1" for Tree cover) to uint8 DataArrays of per-class probability (0-100). Pixels with any
        NaN feature are nodata.

    Raises:
        LdnError: If the dataset's variables are not exactly the model's features.
    """
    # The features must match the model's exactly. Extra ones would also wrongly mask pixels as nodata below.
    missing = set(model.feature_names_in_) - set(ds.data_vars)
    extra = set(ds.data_vars) - set(model.feature_names_in_)
    if missing or extra:
        raise LdnError(f"Dataset features don't match the model. Missing: {sorted(missing)}, extra: {sorted(extra)}")

    table = np.stack([ds[name].values.ravel() for name in model.feature_names_in_], axis=1)
    valid = ~np.isnan(table).any(axis=1)
    proba = np.full((len(table), len(model.classes_)), np.nan, dtype=np.float32)
    if valid.any():
        proba[valid] = model.predict_proba(pd.DataFrame(table[valid], columns=model.feature_names_in_))
    proba = proba.reshape(ds.y.size, ds.x.size, -1)
    # Round, as casting truncates (e.g. a probability of 99.9 would become 99). NaN where a pixel is nodata.
    percent = np.round(proba * 100)

    def to_uint8(values: np.ndarray) -> xr.DataArray:
        """Wrap values on the dataset's y/x grid as uint8, with NaN as nodata_value."""
        return xr.DataArray(np.nan_to_num(values, nan=nodata_value).astype("uint8"), coords={"y": ds.y, "x": ds.x})

    # NaN (nodata) compares False, so nodata pixels are never confident.
    confident = percent.max(axis=-1) >= probability_threshold
    best = model.classes_[np.nan_to_num(proba, nan=0).argmax(axis=-1)]
    classification = to_uint8(np.where(confident, best, nodata_value))
    # Columns follow model.classes_, so bands are named by class value.
    probabilities = {f"probability_{int(c)}": to_uint8(percent[..., i]) for i, c in enumerate(model.classes_)}
    return classification, probabilities


def _valid_pixels(data: xr.Dataset) -> xr.DataArray:
    """True where every GeoMAD band has data: not NaN and not its declared nodata (e.g. 0 for reflectance).

    Args:
        data: Raw GeoMAD dataset, loaded with odc-stac so each band's nodata is set from STAC.

    Returns:
        Boolean DataArray on the dataset's grid.
    """
    valid = True
    for band in data.data_vars:
        valid = valid & data[band].notnull()
        if data[band].odc.nodata is not None:
            valid = valid & (data[band] != data[band].odc.nodata)
    return valid


# Nodata for the gap_filled band, which holds the signed year offset (source year - year) where a pixel was filled.
GAP_FILLED_NODATA = 0


def gap_fill(data: xr.Dataset, year: int, max_years: int) -> tuple[xr.Dataset, xr.DataArray]:
    """Fill nodata pixels of one year from the nearest years with data.

    Whole pixels (all bands) are taken from a single year, so bands stay consistent like a geomedian. Years are tried
    nearest first: year - 1, year + 1, year - 2, year + 2, ... up to max_years away. When the years before and after
    are equally near and both have data, the year before is used. Years outside the data (e.g. before 2000) are skipped,
    so the first and last years only fill from one direction.

    Args:
        data: Raw GeoMAD dataset with a time dimension of one step per year, including year.
        year: Year to fill.
        max_years: Furthest number of years away to fill from.

    Returns:
        The filled dataset for year (no time dimension), and an int8 DataArray of the signed offset to the year each
        filled pixel's data came from (-1 = year before, +1 = year after), GAP_FILLED_NODATA where not filled.
    """
    years = data.time.dt.year.values.tolist()
    filled = data.isel(time=years.index(year), drop=True).compute()
    invalid = ~_valid_pixels(filled)
    gap_filled = xr.full_like(invalid, GAP_FILLED_NODATA, dtype="int8")
    if not invalid.any():
        return filled, gap_filled  # Other years are lazy, so they're never read.

    # One year at a time, nearest first, stopping once every gap is filled so further years are never read.
    for k in range(1, max_years + 1):
        for source_year in [year - k, year + k]:
            if source_year not in years or not invalid.any():
                continue
            source = data.isel(time=years.index(source_year), drop=True).compute()
            take = invalid & _valid_pixels(source)
            filled = filled.where(~take, source)
            gap_filled = gap_filled.where(~take, source_year - year)
            invalid = invalid & ~take

    return filled, gap_filled.astype("int8")


def source_years(gap_filled: xr.DataArray, year: int) -> set[int]:
    """Years the gap filled data came from: the year itself and the years any pixels were filled from.

    Args:
        gap_filled: Signed year offsets from gap_fill, GAP_FILLED_NODATA where not filled.
        year: Year being classified.

    Returns:
        Set of years.
    """
    return {year} | {year + int(offset) for offset in np.unique(gap_filled) if offset != GAP_FILLED_NODATA}


class LulcProcessor(Processor):
    """Processor that scales GeoMAD, computes indices, loads terrain, and predicts classes."""

    def __init__(
        self,
        model: RandomForestClassifier,
        logger: logging.Logger,
        probability_threshold: float,
        nodata_value: int,
        year: str,
        geobox: GeoBox,
        gap_fill_years: int,
        **kwargs,
    ):
        """Create a LULC prediction/classification processor.

        Args:
            model: Fitted scikit-learn RandomForestClassifier.
            geobox: Tile geobox (unpadded) the output is cropped to.
            nodata_value: Integer nodata value for output bands.
            probability_threshold: Probability threshold for classification.
            logger: Logger instance.
            year: Year being classified.
            gap_fill_years: Furthest number of years away to gap fill from, 0 for no gap filling.
        """
        super().__init__(**kwargs)
        self._model = model
        self._probability_threshold = probability_threshold
        self._nodata_value = nodata_value
        self._logger = logger
        self._year = year
        self._geobox = geobox
        self._gap_fill_years = gap_fill_years

    def process(self, input_data: xr.Dataset) -> xr.Dataset:
        """Build features (scaled GeoMAD, indices, DEM terrain) and predict/classify LULC.

        Args:
            input_data: Raw GeoMAD bands loaded on the tile geobox padded by FOCAL_PAD pixels, with one time step per
                year for the year being classified and the gap fill years. The features (scaled bands, indices,
                terrain and focal statistics) are built from it here.

        Returns:
            Dataset with classification, probability and gap_filled bands.
        """
        self._logger.info(f"Gap filling from up to {self._gap_fill_years} years away")
        geomad, gap_filled = gap_fill(input_data, int(self._year), self._gap_fill_years)
        # Before cropping: the padding's pixels are used by the focal statistics too.
        self._source_years = source_years(gap_filled, int(self._year))

        self._logger.info("Building features: scaling GeoMAD, computing indices, loading DEM terrain, focal statistics")
        # Only the focal statistics the model uses are computed. Crop back to the tile once they're complete.
        merged = crop_to_geobox(make_features(geomad, list(self._model.feature_names_in_)), self._geobox)

        self._logger.info("Running LULC prediction")
        classification, probabilities = do_prediction(
            merged, self._model, self._probability_threshold, self._nodata_value
        )

        output = xr.Dataset({"classification": classification, **probabilities})
        for var in output.data_vars:
            output[var].odc.nodata = self._nodata_value
            output[var].attrs["_FillValue"] = self._nodata_value

        output["gap_filled"] = crop_to_geobox(gap_filled, self._geobox)
        output["gap_filled"].odc.nodata = GAP_FILLED_NODATA
        output["gap_filled"].attrs["_FillValue"] = GAP_FILLED_NODATA

        return _set_stac_properties(output, year=self._year)

    def used_items(self, items: ItemCollection) -> list[Item]:
        """The input items from the years the processed data came from, for the STAC item's derived_from links.

        Args:
            items: Items searched for the tile, its neighbours and the gap fill years.

        Returns:
            Items from the year being classified and the years used for gap filling.
        """
        return [item for item in items if item.datetime.year in self._source_years]


# TODO: Handle different bucket styles in _load_joblib_model
def _load_joblib_model(model_path: str):
    """Load a joblib model from a local file or URL.

    Args:
        model_path: Local path or HTTPS URL to a .joblib model file.

    Returns:
        The loaded model.

    Raises:
        LdnError: If model_path is not a .joblib file or HTTPS URL, or the model cannot be loaded.
    """
    if model_path.startswith("https://"):
        # Loaded in memory, not saved to disk: many tasks on one node would otherwise fill its disk with copies.
        logger.info(f"Downloading model from {model_path}")
        # Raises HTTPError for an error status.
        with urlopen(model_path, timeout=120) as response:
            model = io.BytesIO(response.read())

    elif model_path.endswith(".joblib"):
        logger.info("Model path is a local joblib file, using directly.")
        model = model_path

    else:
        raise LdnError(f"Model path must be a '.joblib' file or a URL to a '.joblib' file, not {model_path}")

    try:
        return joblib_load(model)
    except Exception as e:
        raise LdnError(f"Failed to load model from {model_path}") from e


def _set_stac_properties(ds: xr.Dataset, year: str) -> xr.Dataset:
    """Set STAC temporal properties on the output LULC dataset."""

    ds.attrs["stac_properties"] = {
        "datetime": f"{year}-06-30T00:00:00Z",
        "created": dt.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }

    return ds


def _add_lulc_stac_metadata(item: Item, model_path: str, nodata_value: int) -> None:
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


# The latest model, on DEP staging until it's published to Source.Coop.
_MODEL_BUCKET = "dep-public-staging"
DEFAULT_MODEL_PATH = (
    f"{get_pathstyle_url_base(_MODEL_BUCKET)}/{model_key(_MODEL_BUCKET, MODEL_VERSION, f'{MODEL_NAME}.joblib')}"
)


def run_classify_task(
    tile_id: Annotated[str, typer.Option(help="Tile ID to classify LULC for, e.g. '136_142'.")],
    year: Annotated[str, typer.Option(help="Year to classify LULC for.")],
    region: Annotated[
        Literal["pacific", "non-pacific"],
        typer.Option(help="Region tile belongs to. Can be 'pacific' or 'non-pacific'."),
    ],
    single_region_geomad: Annotated[
        bool,
        typer.Option(
            help="Whether to read GeoMAD from the owner's single region index (e.g. 'dep_ls_geomad') "
            "or the many-region index (e.g. 'ls_geomad', as on Source.Coop).",
        ),
    ],
    geomad_bucket: Annotated[str, typer.Option(help="S3 bucket for GeoMAD data.")],
    output_bucket: Annotated[str, typer.Option(help="S3 bucket to write LULC data to.")],
    version: Annotated[
        str, typer.Option(help=f"Version of training data to output e.g. '{LULC_VERSION}'.")
    ] = LULC_VERSION,
    geomad_version: Annotated[
        str, typer.Option(help=f"Version of the GeoMAD data to use e.g. '{GEOMAD_VERSION}'.")
    ] = GEOMAD_VERSION,
    product_owner: Annotated[str | None, typer.Option(help="Override the region-derived owner prefix.")] = None,
    model_path: Annotated[str, typer.Option(help="Model to use for LULC classification.")] = DEFAULT_MODEL_PATH,
    decimated: Annotated[bool, typer.Option(help="Lower resolution data for faster processing/testing.")] = False,
    integration_test: Annotated[
        bool, typer.Option(help="Integration test mode: use decimated data for faster processing.")
    ] = False,
    overwrite: Annotated[bool, typer.Option(help="Whether to overwrite existing LULC classification.")] = False,
    probability_threshold: Annotated[
        float,
        typer.Option(
            help="Probability threshold (0-100) for classifying a pixel as the target class. "
            "Higher values mean only pixels with higher predicted probability will be classified as the target class.",
        ),
    ] = 30.0,
    nodata_value: Annotated[
        int, typer.Option(help="Value to use for NoData pixels in the output. Must be an integer between 0 and 255.")
    ] = LULC_NODATA,
    memory_limit: Annotated[str, typer.Option(help="Per-worker Dask memory limit.")] = "10GB",
    n_workers: Annotated[int, typer.Option(help="Number of Dask workers.")] = 2,
    threads_per_worker: Annotated[int, typer.Option(help="Threads per Dask worker.")] = 4,
    xy_chunk_size: Annotated[
        int,
        typer.Option(
            help="Chunk size in pixels for x and y dimensions. Larger chunk sizes may be faster but use more memory."
        ),
    ] = 1024,
    sensor: Annotated[str, typer.Option(help="Sensor to use for LULC classification. Defaults to 'ls'.")] = SENSOR,
    collection_url_root: Annotated[
        str | None,
        typer.Option(
            help="Override the default collection URL root"
            " e.g for a STAC API like 'https://stac.digitalearthpacific.org/collections'"
        ),
    ] = None,
    gap_fill_years: Annotated[
        int,
        typer.Option(
            help="Fill nodata pixels from the nearest year with data, up to this many years either side. "
            "The year before wins a tie with the year after. 0 disables."
        ),
    ] = 2,
) -> None:
    """Run LULC prediction for a single tile and year, writing results to S3.

    GeoMAD is loaded straight onto the tile geobox, which is the GeoMAD item's native grid, so no reprojection is
    needed and antimeridian-crossing tiles load correctly.
    """
    if not 2000 <= int(year) <= 2025:
        raise LdnError("Year must be between 2000 and 2025.")

    logger.info(f"Starting processing. Tile ID: {tile_id}, Year: {year}, Region: {region}, Version: {version}.")
    logger.info(
        f"Dask config: n_workers={n_workers}, threads_per_worker={threads_per_worker}, "
        f"memory_limit={memory_limit}, xy_chunk_size={xy_chunk_size}"
    )

    if geomad_version != GEOMAD_VERSION:
        logger.info(
            f"Overriding the latest GeoMAD version ({GEOMAD_VERSION}) with the specified version ({geomad_version})."
        )
    if version != LULC_VERSION:
        logger.info(
            f"Overriding the latest LULC prediction version ({LULC_VERSION}) with the specified version ({version})."
        )

    tile_id_tuple = parse_tile_id(tile_id)

    logger.info("Getting gridspec and geobox for tile")
    grid = get_gridspec(region)
    geobox = grid.tile_geobox(tile_id_tuple)

    if decimated:
        logger.warning("Warning, using decimated (low resolution) for testing purposes.")
        geobox = geobox.zoom_out(10)

    if integration_test:
        logger.warning("Integration test mode: using 5x5 pixel geobox for very fast processing.")
        geobox = geobox[0:5, 0:5]
        n_workers = 1
        threads_per_worker = 1
        memory_limit = "1GB"

    configure_s3_access_profile()  # Access must be configured here for Dask.

    # TODO: Could this block be a function because it will be done in cli_stac_collection.py?
    _is_source_coop = is_bucket_source_coop(output_bucket)
    public_url = get_public_url_base(output_bucket)
    if _is_source_coop:
        public_url = f"{public_url}/{SOURCE_COOP_PREFIX_LULC}"
    collection_url_root = collection_url_root or f"{public_url}/collections"

    owner = owner_for_region(region, product_owner)

    components = build_pipeline_components(
        tile_id_tuple,
        year,
        version,
        output_bucket,
        owner,  # LULC output is always written under an owner prefix (e.g. 'dep_ls_lulc').
        LULC_DATASET_ID,
        SOURCE_COOP_PREFIX_LULC if _is_source_coop else None,
        overwrite,
        collection_url_root=collection_url_root,
        s3_client=s3_client,
        sensor=sensor,
    )
    if components is None:
        return  # Skip due to no overwrite.
    itempath, stac_creator, writer = components

    # After the overwrite check, so skipped tasks don't download the model.
    logger.info("Loading model")
    loaded_model = _load_joblib_model(model_path)

    searcher = GeomadSearcher(
        geomad_bucket,
        region,
        product_owner,
        single_region_geomad,
        sensor,
        geomad_version,
        year,
        tile_id_tuple,
        gap_fill_years,
    )

    loader = PaddedOdcLoader(
        bands=GEOMAD_BANDS,
        chunks={"x": xy_chunk_size, "y": xy_chunk_size},
        fail_on_error=True,  # We control the geomad data so it shouldn't fail.
    )

    processor = LulcProcessor(
        model=loaded_model,
        nodata_value=nodata_value,
        logger=logger,
        probability_threshold=probability_threshold,
        year=year,
        geobox=geobox,
        gap_fill_years=gap_fill_years,
    )

    try:
        with DaskClient(
            n_workers=n_workers,
            threads_per_worker=threads_per_worker,
            memory_limit=memory_limit,
        ):
            paths = AwsStacTask(
                itempath=itempath,
                id=tile_id_tuple,
                area=geobox,
                searcher=searcher,
                loader=loader,
                processor=processor,
                providers=stac_providers(LULC_DATASET_ID, _is_source_coop),
                processing_software=[
                    "ldn",
                    "dep-tools",
                    "odc-stac",
                    "odc-geo",
                    "rasterio",  # TODO: Remove this now?
                    "gdal",
                    "numpy",
                    "scipy",
                    "xarray",
                    "scikit-learn",
                ],
                update_item=partial(_add_lulc_stac_metadata, model_path=model_path, nodata_value=nodata_value),
                used_items=processor.used_items,
                logger=logger,
                writer=writer,
                stac_creator=stac_creator,
                collection=source_coop_collection(sensor, LULC_DATASET_ID) if _is_source_coop else None,
            ).run()
            logger.info(
                f"Completed processing. Wrote {len(paths)} files to {itempath.stac_path(tile_id_tuple, absolute=True)}"
            )

    except Exception:
        logger.exception("Failed to process with error")
        raise  # let it exit 1 naturally with full traceback
