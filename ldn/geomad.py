import logging
from collections.abc import Callable, Iterable
from enum import IntEnum
from typing import Literal

import numpy as np
from datacube_compute import geomedian_with_mads
from dep_tools.loaders import OdcLoader
from dep_tools.processors import Processor
from dep_tools.searchers import PystacSearcher
from dep_tools.stac_utils import set_stac_properties
from odc.algo import mask_cleanup
from xarray import DataArray, Dataset

from ldn.aws import configure_s3_requester_pays
from ldn.grids import get_gridspec
from ldn.pipeline import AwsStacTask, SkipTask, build_pipeline_components, run_task, task_geobox
from ldn.stac import geomad_thumbnail
from ldn.utils import (
    EARTH_SEARCH_CATALOG,
    GEOMAD_DATASET_ID,
    GEOMAD_VERSION,
    LANDSAT_OFFSET,
    LANDSAT_SCALE,
    LS7_YEAR_THRESHOLD,
    REFLECTANCE_BANDS,
    SOURCE_COOP_PREFIX_GEOMAD,
    is_bucket_source_coop,
    owner_for_region,
    parse_tile_id,
    product_url,
    source_coop_collection,
)

logger = logging.getLogger(__name__)

USGS_COLLECTION = "landsat-c2-l2"

LANDSAT_BANDS = ["qa_pixel", "qa_radsat", *REFLECTANCE_BANDS]

qa_bands = {"qa_pixel", "qa_radsat"}


def http_to_s3_url(http_url):
    """Convert a USGS HTTP URL to an S3 URL"""
    s3_url = http_url.replace("https://landsatlook.usgs.gov/data", "s3://usgs-landsat").rstrip(":1")
    return s3_url


def fuse_qa_pixel(dst, src):
    """Fuse qa_pixel by copying src where dst is fill (0 or 1).

    dst = earlier image on the same solarday
    src = later image on the same solarday.
    This is used to preserve qa_pixel values for pixels that are nodata in earlier
    images but not later images on the same solarday.

    qa_pixel uses bit 0 as Fill, so fill=1 in metadata. But actual
    nodata pixels can also be 0 (no bits set). This function treats
    both 0 and 1 as empty and overwrites them with src.
    """
    np.copyto(dst, src, where=((dst == 0) | (dst == 1)))


ODC_LOAD_NODATA_VAL = 0


# Landsat Collection 2 QA_PIXEL bits.
# https://www.usgs.gov/landsat-missions/landsat-collection-2-quality-assessment-bands
class QaFlag(IntEnum):
    FILL = 0
    DILATED_CLOUD = 1
    CIRRUS = 2
    CLOUD = 3
    CLOUD_SHADOW = 4
    SNOW = 5
    CLEAR = 6
    WATER = 7


# 2-bit confidence fields, by their lowest bit. Values: 0 none, 1 low, 2 medium, 3 high.
class QaConfidence(IntEnum):
    CLOUD = 8
    CLOUD_SHADOW = 10
    SNOW = 12
    CIRRUS = 14


LOW, MEDIUM, HIGH = 1, 2, 3


def _flag(qa: DataArray, flag: QaFlag) -> DataArray:
    """Check whether a single QA_PIXEL bit flag is set."""
    return ((qa >> flag) & 1) == 1


def _confidence(qa: DataArray, conf: QaConfidence) -> DataArray:
    """Extract a 2-bit QA_PIXEL confidence level (0=none, 1=low, 2=medium, 3=high)."""
    return (qa >> conf) & 0b11


QA_CLASSES: dict[str, Callable[[DataArray], DataArray]] = {
    "dilated_cloud": lambda qa: _flag(qa, QaFlag.DILATED_CLOUD),
    "cirrus": lambda qa: _flag(qa, QaFlag.CIRRUS),
    "cloud": lambda qa: _flag(qa, QaFlag.CLOUD),
    "cloud_shadow": lambda qa: _flag(qa, QaFlag.CLOUD_SHADOW),
    "snow": lambda qa: _flag(qa, QaFlag.SNOW),
    "not_clear": lambda qa: ~(_flag(qa, QaFlag.CLEAR) | _flag(qa, QaFlag.WATER)),
    "cloud_conf": lambda qa: _confidence(qa, QaConfidence.CLOUD) >= MEDIUM,
    "shadow_conf": lambda qa: _confidence(qa, QaConfidence.CLOUD_SHADOW) >= MEDIUM,
    "snow_conf": lambda qa: _confidence(qa, QaConfidence.SNOW) >= MEDIUM,
    "cirrus_conf": lambda qa: _confidence(qa, QaConfidence.CIRRUS) >= MEDIUM,
}


QA_PIXEL_FILTERS: dict[str, list[tuple[str, int]]] = {
    # Thin ring around cloud that opening would erase. Dilate to catch bright cloud edges.
    "dilated_cloud": [("dilation", 1)],
    # Landsat 8/9 only. Mostly covered by cloud_conf, kept for sites with heavy cirrus.
    "cirrus": [],
    # Cloud pixels are already masked by cloud_conf, so only the dilation adds coverage.
    "cloud": [("dilation", 2)],
    # Catches bright pixels mislabelled as snow, e.g. in PNG.
    "snow": [],
    # Medium or high cloud confidence. Does most of the work.
    "cloud_conf": [],
    # CFMask under-flags shadow edges, so dilate.
    "cloud_shadow": [("dilation", 2)],
}

# Reflectance thresholds for hard white cloud missed by CFMask.
_CLOUD_BLUE_MIN = 0.35  # beaches rarely exceed this
_CLOUD_WHITENESS_MAX = 0.15  # beaches are warmer toned, not truly white/grey


def _to_reflectance(da: DataArray) -> DataArray:
    """Convert raw Collection 2 SR DN to reflectance, clipped to valid range."""
    return (da * LANDSAT_SCALE + LANDSAT_OFFSET).clip(0.0, 1.0)


def _nodata_mask(ds: Dataset, spectral_bands: list[str], nodata_value: int) -> DataArray:
    """Build a boolean mask for pixels where any spectral band is nodata or QA_PIXEL fill bit is set.

    Args:
        ds: Input dataset with Landsat bands.
        spectral_bands: Spectral band names to check for nodata_value.
        nodata_value: Value used to identify nodata pixels.

    Returns:
        Boolean DataArray where True marks nodata or fill pixels.
    """
    mask = ds[spectral_bands[0]] == nodata_value
    for band in spectral_bands[1:]:
        mask = mask | (ds[band] == nodata_value)
    if "qa_pixel" in ds.data_vars:
        mask = mask | _flag(ds["qa_pixel"], QaFlag.FILL)
    return mask


def _qa_pixel_mask(
    ds: Dataset,
    qa_filters: dict[str, Iterable[tuple[str, int]]],
) -> DataArray | None:
    """Build a combined cloud mask by applying morphological cleanup per QA_PIXEL class.

    Args:
        ds: Input dataset containing qa_pixel.
        qa_filters: Mapping from QA_CLASSES key to a sequence of morphological
            (operation, radius) tuples. An empty sequence masks the raw flag with no morphology.

    Returns:
        Boolean DataArray where True marks masked pixels, or None if qa_pixel or qa_filters is absent.
    """
    if "qa_pixel" not in ds.data_vars or not qa_filters:
        return None

    qa = ds["qa_pixel"]
    valid = ~_flag(qa, QaFlag.FILL) & (qa != ODC_LOAD_NODATA_VAL)
    combined: DataArray | None = None
    for name, ops in qa_filters.items():
        class_mask = valid & QA_CLASSES[name](qa)
        if ops:
            class_mask = mask_cleanup(class_mask, ops)
        combined = class_mask if combined is None else (combined | class_mask)
    return combined


def _saturated_mask(ds: Dataset) -> DataArray | None:
    """Build a boolean mask for radiometrically saturated pixels flagged in qa_radsat.

    Args:
        ds: Input dataset with optional qa_radsat band.

    Returns:
        Boolean DataArray where True marks saturated pixels, or None if qa_radsat is absent.
    """
    if "qa_radsat" not in ds.data_vars:
        return None
    # In qa_radsat, 0 means no bits are set (no bands saturated), so mask any non-0 values.
    return ds["qa_radsat"] != 0


def _blue_white_cloud_mask(ds: Dataset) -> DataArray:
    """Build a boolean mask for hard white cloud missed by CFMask using spectral indices.

    Detects bright, spectrally flat (white/grey) pixels via blue reflectance and a
    visible-band whiteness index. Operates in reflectance space without modifying ds.

    Args:
        ds: Dataset with unscaled Collection 2 SR RGB bands.

    Returns:
        Boolean DataArray where True marks bright white cloud pixels.
    """
    blue = _to_reflectance(ds["blue"])
    green = _to_reflectance(ds["green"])
    red = _to_reflectance(ds["red"])
    mean_vis = (blue + green + red) / 3.0
    whiteness = (abs(blue - mean_vis) + abs(green - mean_vis) + abs(red - mean_vis)) / mean_vis.where(mean_vis != 0)
    return (blue > _CLOUD_BLUE_MIN) & (whiteness < _CLOUD_WHITENESS_MAX)


def mask_clouds(
    ds: Dataset,
    qa_filters: dict[str, Iterable[tuple[str, int]]] | None = None,
    mask_saturated: bool = True,
    mask_blue_white_cloud: bool = True,
    nodata_value: int = ODC_LOAD_NODATA_VAL,
) -> Dataset:
    """Mask nodata, per-class QA_PIXEL clouds, saturated pixels, and hard white clouds.

    Morphological filters (opening, closing, dilation, etc.) are applied per QA_PIXEL
    class so they do not widen non-cloud artefacts such as Landsat 7 SLC-off gaps or
    sensor saturation holes. Masks all spectral bands in one pass without mutating ds;
    QA bands are preserved unchanged.

    Args:
        ds: Input dataset containing spectral bands, qa_pixel, and optionally qa_radsat.
        qa_filters: Per-class QA_PIXEL filter config. Defaults to QA_PIXEL_FILTERS.
        mask_saturated: Whether to mask radiometrically saturated pixels in qa_radsat.
        mask_blue_white_cloud: Whether to mask bright white clouds missed by CFMask.
        nodata_value: Value used to identify and fill masked pixels.

    Returns:
        New dataset with spectral bands masked and QA bands unchanged.
    """
    spectral_bands = [b for b in ds.data_vars if b not in qa_bands]
    active_filters = QA_PIXEL_FILTERS if qa_filters is None else qa_filters

    combined = _nodata_mask(ds, spectral_bands, nodata_value)
    extras = [_qa_pixel_mask(ds, active_filters)]
    if mask_saturated:
        extras.append(_saturated_mask(ds))
    if mask_blue_white_cloud:
        extras.append(_blue_white_cloud_mask(ds))
    for extra in extras:
        if extra is not None:
            combined = combined | extra

    # Must use "other=" here so uint16 values don't get converted to float32 with nan.
    return ds.assign({band: ds[band].where(~combined, other=nodata_value) for band in spectral_bands})


class InsufficientScenesError(SkipTask):
    """Raised when there are too few timesteps to process."""


class GeoMADProcessor(Processor):
    """Processor that masks clouds and computes the geomedian and median absolute deviations of Landsat scenes."""

    def __init__(
        self,
        year: str,
        min_timesteps: int,
        geomad_options: dict,
        drop_vars: list[str],
    ) -> None:
        """Create a GeoMAD processor.

        Args:
            year: Year being processed, for the STAC datetime.
            min_timesteps: Fewest timesteps to process, else InsufficientScenesError is raised.
            geomad_options: Keyword arguments for datacube_compute.geomedian_with_mads.
            drop_vars: Variables to drop after cloud masking, e.g. the QA bands.
        """
        super().__init__()
        self.year = year
        self.min_timesteps = min_timesteps
        self.geomad_options = geomad_options
        self.drop_vars = drop_vars

    def process(self, ds: Dataset) -> Dataset:
        """Mask clouds, then compute the GeoMAD and load it before writing."""
        if ds.time.size < self.min_timesteps:
            raise InsufficientScenesError(f"{ds.time.size} is less than {self.min_timesteps} timesteps")

        ds = mask_clouds(ds)
        data = ds.drop_vars(self.drop_vars)
        geomad = geomedian_with_mads(data, **self.geomad_options).compute()

        # Before 2013 the inputs include a buffer year either side, so start and end cover all the years loaded.
        years = data.time.dt.year
        return set_stac_properties(
            data,
            geomad,
            period=self.year,
            window=f"{int(years.min())}/{int(years.max())}",
            nominal_datetime=f"{self.year}-06-30T00:00:00Z",
        )


def count_scenes(
    tile_id_tuple: tuple[int, int], region: Literal["pacific", "non-pacific"], year: str, include_t2: bool
) -> int:
    """Count the days with tier 1 (or tier 1 and 2) Landsat scenes for a tile and year.

    Args:
        tile_id_tuple: The tile's (x, y) index in the grid.
        region: The tile's grid region.
        year: The year to count.
        include_t2: Count tier 2 scenes too.

    Returns:
        The number of days with scenes.
    """
    grid = get_gridspec(region=region)
    geobox = grid.tile_geobox(tile_id_tuple)

    query = {} if include_t2 else {"landsat:collection_category": {"in": ["T1"]}}

    searcher = PystacSearcher(
        catalog=EARTH_SEARCH_CATALOG,
        collections=[USGS_COLLECTION],
        datetime=year,
        query=query,
        raise_empty_collection_error=False,  # Don't raise an error if no scenes found, just return count of 0
    )

    items = searcher.search(geobox)

    dates = {item.datetime.date() for item in items}
    count = len(dates)

    log_t2 = "(T1 and T2)" if include_t2 else "(T1 only)"
    logger.info(f"Found {count} {log_t2} scenes for this tile/year (grouped by day)")

    return count


def run_geomad_task(
    tile_id: str,
    year: str,
    version: str,
    region: Literal["pacific", "non-pacific"],
    output_bucket: str,
    overwrite: bool,
    decimated: bool,
    integration_test: bool,
    ls7_buffer_years: int,
    memory_limit: str,
    n_workers: int,
    threads_per_worker: int,
    xy_chunk_size: int,
    geomad_threads: int,
    collection_url_root: str | None,
    sensor: str,
) -> None:
    """Run GeoMAD processing on a single tile for a year.

    Searches USGS STAC for Landsat scenes covering the given tile and year,
    applies cloud masking, computes the geometric median and median absolute
    deviations (GeoMAD), and writes COG outputs to S3.

    For years in the Landsat 7 era (<={LS7_YEAR_THRESHOLD}), a buffered temporal window
    controlled by --ls7-buffer-years is used to gather enough clear
    observations. Pacific tiles may additionally include Tier 2 data.
    """

    logger.info(
        f"tile={tile_id} year={year} version={version} region={region} output_bucket={output_bucket} "
        f"overwrite={overwrite} decimated={decimated} geomad_threads={geomad_threads}",
    )
    logger.info(
        f"Dask config: n_workers={n_workers}, threads_per_worker={threads_per_worker}, "
        f"memory_limit={memory_limit}, xy_chunk_size={xy_chunk_size}"
    )

    if version != GEOMAD_VERSION:
        logger.info(f"Overriding the latest GeoMAD version ({GEOMAD_VERSION}) with the specified version ({version}).")

    tile_id_tuple = parse_tile_id(tile_id)

    year_int = int(year)
    search_year = year
    search_kwargs: dict = {"query": {"landsat:collection_category": {"in": ["T1"]}}}

    min_scenes_threshold = 20

    scene_count_without_t2 = count_scenes(tile_id_tuple=tile_id_tuple, year=year, region=region, include_t2=False)
    logger.info(f"Scene count (tier 1) for tile/year: {scene_count_without_t2}")

    if scene_count_without_t2 >= min_scenes_threshold:
        logger.info(f"Scene count ({scene_count_without_t2}) is sufficient with T1 only.")
        # search_kwargs already set to T1 only, search_year already set to year

    else:
        logger.info(f"Scene count ({scene_count_without_t2}) is below {min_scenes_threshold}, trying with T2 too.")
        scene_count_with_t2 = count_scenes(tile_id_tuple=tile_id_tuple, year=year, region=region, include_t2=True)

        if scene_count_with_t2 >= min_scenes_threshold:
            logger.info(f"Scene count with T2 ({scene_count_with_t2}) is sufficient, using T1 and T2.")
            search_kwargs = {}  # Include T2

        else:
            logger.info(
                f"Scene count with T2 ({scene_count_with_t2}) is still below {min_scenes_threshold}. "
                f"Adding LS7 buffered temporal search as well as T1 and T2 data."
            )
            search_kwargs = {}  # Include T2

            if year_int <= LS7_YEAR_THRESHOLD:
                year_start = year_int - ls7_buffer_years
                year_end = year_int + ls7_buffer_years
                search_year = f"{year_start}/{year_end}"
                logger.info(f"Using {ls7_buffer_years}-year buffered temporal search for LS7 era: {search_year}")
            else:
                logger.info("Not in LS7 era so not using buffered temporal search.")

    geobox = task_geobox(region, tile_id_tuple, decimated, integration_test)
    # GeoMAD output is always written under an owner prefix (e.g. 'dep_ls_geomad').
    owner = owner_for_region(region)

    if integration_test:
        search_kwargs["max_items"] = 4  # Only need 3 but these get merged on solar day.
        n_workers, threads_per_worker, memory_limit = 1, 1, "1GB"

    configure_s3_requester_pays()  # Access must be configured here for Dask.

    _is_source_coop = is_bucket_source_coop(output_bucket)
    collection_url_root = collection_url_root or f"{product_url(output_bucket, GEOMAD_DATASET_ID)}/collections"

    components = build_pipeline_components(
        tile_id_tuple,
        year,
        version,
        output_bucket,
        owner,
        GEOMAD_DATASET_ID,
        SOURCE_COOP_PREFIX_GEOMAD if _is_source_coop else None,
        overwrite,
        collection_url_root=collection_url_root,
        sensor=sensor,
    )
    if components is None:
        return  # Skip due to no overwrite.
    itempath, stac_creator, writer = components

    # Searcher finds STAC Items
    searcher = PystacSearcher(
        catalog=EARTH_SEARCH_CATALOG,
        collections=[USGS_COLLECTION],
        datetime=search_year,
        **search_kwargs,
    )

    # Loader loads the data from STAC Items.
    loader = OdcLoader(
        bands=LANDSAT_BANDS,
        chunks={"x": xy_chunk_size, "y": xy_chunk_size, "time": 1},
        groupby="solar_day",
        fuse_func={
            # This makes the qa_pixel data temporally merge correctly (grouped by solar day).
            "qa_pixel": "ldn.geomad.fuse_qa_pixel",
        },
        fail_on_error=False,  # We don't control the Landsat data so it may have issues. We load what we can.
    )

    processor = GeoMADProcessor(
        year=year,
        geomad_options={
            "work_chunks": (100, 100),
            "num_threads": geomad_threads,
            "maxiters": 100,
            "scale": LANDSAT_SCALE,
            "offset": LANDSAT_OFFSET,
            "is_float": False,
        },
        min_timesteps=3,
        drop_vars=["qa_pixel", "qa_radsat"],
    )

    task = AwsStacTask(
        itempath=itempath,
        id=tile_id_tuple,
        area=geobox,
        searcher=searcher,
        loader=loader,
        processor=processor,
        logger=logger,
        writer=writer,
        stac_creator=stac_creator,
        collection=source_coop_collection(sensor, GEOMAD_DATASET_ID) if _is_source_coop else None,
        thumbnail=geomad_thumbnail,
    )
    run_task(task, n_workers, threads_per_worker, memory_limit)
