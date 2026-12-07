import logging
from collections.abc import Iterable
from typing import Literal

import numpy as np
from datacube_compute import geomedian_with_mads
from dep_tools.loaders import OdcLoader
from dep_tools.processors import Processor
from dep_tools.searchers import PystacSearcher
from dep_tools.stac_utils import set_stac_properties
from odc.algo import mask_cleanup
from xarray import DataArray, Dataset

from ldn.aws import configure_s3_access_profile
from ldn.grids import get_gridspec
from ldn.pipeline import AwsStacTask, SkipTask, build_pipeline_components, run_task, task_geobox
from ldn.stac import geomad_thumbnail
from ldn.utils import (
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

USGS_CATALOG = "https://earth-search.aws.element84.com/v1"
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


def mask_nodata(ds: Dataset, nodata_value: int = 0) -> Dataset:
    """Mask nodata and fill pixels, preserving QA bands.

    Applies masking only to spectral bands so that qa_pixel and
    qa_radsat retain their original values for downstream use.

    Args:
        ds: Input dataset with Landsat bands.
        nodata_value: Value used to identify and fill nodata pixels.

    Returns:
        Dataset with spectral bands masked, QA bands unchanged.
    """
    spectral_bands = [b for b in ds.data_vars if b not in qa_bands]

    # Combine nodata from all spectral bands into a single mask.
    nodata_mask = np.zeros_like(ds[spectral_bands[0]], dtype=bool)
    for band in spectral_bands:
        nodata_mask = nodata_mask | (ds[band] == nodata_value)

    if "qa_pixel" in ds.data_vars:
        FILL = 0
        fill_mask = (ds["qa_pixel"].astype(int) & (1 << FILL)) != 0
        nodata_mask = nodata_mask | fill_mask

    for sband in spectral_bands:
        # Must use "other=" here so uint16 values don't get converted to float32 with nan.
        ds[sband] = ds[sband].where(~nodata_mask, other=nodata_value)

    return ds


# TODO: Look into sr_qa_aerosol band for masking haze.
def mask_qa_pixel(
    ds: Dataset,
    filters: Iterable[tuple[str, int]] | None = None,
    mask_shadow: bool = True,
    nodata_value: int = 0,
) -> Dataset:
    """Mask out cloud, cirrus, snow and optionally shadow pixels using qa_pixel bits.

    Only masks spectral bands, preserving qa_pixel and qa_radsat.

    Keep logic: Clear bit set AND cloud/cirrus confidence fields are
    low or none.

    Mask logic: any of Dilated Cloud, Cirrus, Cloud bits set, or
    pixel not in keep set. Morphological filters are applied only to
    this cloud/cirrus mask.

    Shadow and snow are added after morphological filtering so they
    are not widened. They use both bit flags and confidence fields
    (medium or high confidence triggers masking).

    Args:
        ds: Input xarray Dataset.
        filters: Morphological filter sequence applied to the cloud mask only.
        mask_shadow: Whether to mask cloud shadow (bit 4 or confidence >= 2).
        nodata_value: Value to fill masked pixels with.

    Returns:
        Masked xarray Dataset with QA bands preserved.
    """
    DILATED_CLOUD = 1
    CIRRUS = 2
    CLOUD = 3
    CLOUD_SHADOW = 4
    SNOW = 5
    CLEAR = 6
    WATER = 7

    qa_pixel = ds["qa_pixel"]
    valid = (qa_pixel != 0) & (qa_pixel != 1)

    # Confidence fields (2-bit each): 0=None, 1=Low, 2=Medium, 3=High
    cloud_confidence = (qa_pixel >> 8) & 3
    shadow_confidence = (qa_pixel >> 10) & 3
    snow_confidence = (qa_pixel >> 12) & 3
    cirrus_confidence = (qa_pixel >> 14) & 3

    # Keep logic uses only cloud/cirrus confidence for the cloud mask
    # that gets morphologically filtered. Shadow/snow confidence is
    # applied separately after filtering so they are not widened.
    is_clear = (qa_pixel & (1 << CLEAR)) != 0
    cloud_cirrus_conf_low = (cloud_confidence <= 1) & (cirrus_confidence <= 1)
    is_water = (qa_pixel & (1 << WATER)) != 0
    keep = (is_clear | is_water) & cloud_cirrus_conf_low

    # Explicitly mask bad bits regardless of Clear.
    bad_bits = (1 << DILATED_CLOUD) | (1 << CIRRUS) | (1 << CLOUD)
    has_bad_bit = (qa_pixel & bad_bits) != 0

    # Cloud mask for morphological filtering (only cloud/cirrus bits).
    cloud_mask = valid & (has_bad_bit | ~keep)

    if filters is not None:
        cloud_mask = mask_cleanup(cloud_mask, filters)

    # Add shadow and snow after morphological filters so they are not widened.
    if mask_shadow:
        shadow_mask = ((qa_pixel & (1 << CLOUD_SHADOW)) != 0) | (shadow_confidence >= 2)
        cloud_mask = cloud_mask | (valid & shadow_mask)

    snow_mask = ((qa_pixel & (1 << SNOW)) != 0) | (snow_confidence >= 2)
    cloud_mask = cloud_mask | (valid & snow_mask)

    spectral_bands = [b for b in ds.data_vars if b not in qa_bands]
    for band in spectral_bands:
        ds[band] = ds[band].where(~cloud_mask, other=nodata_value)

    return ds


def mask_saturated(ds: Dataset, nodata_value: int = 0) -> Dataset:
    """Mask saturated pixels, preserving QA bands.

    Args:
        ds: Input dataset with qa_radsat band.
        nodata_value: Value to fill masked pixels with.

    Returns:
        Dataset with spectral bands masked where saturated, QA bands unchanged.
    """
    if "qa_radsat" in ds.data_vars:
        # In qa_radsat, 0 means: no bits are set, so no bands are saturated.
        # So mask any non-0 values.
        saturated_mask = ds["qa_radsat"] != 0
        spectral_bands = [b for b in ds.data_vars if b not in qa_bands]
        for band in spectral_bands:
            ds[band] = ds[band].where(~saturated_mask, other=nodata_value)

    return ds


# Custom mask cloud function that uses whiteness, blueness etc.
# This masks pixels that are clearly snow, but are not labelled as cloud in qa_pixel.

# Reflectance thresholds for hard cloud detection
_CLOUD_BLUE_MIN = 0.35  # beaches rarely exceed this
_CLOUD_WHITENESS_MAX = 0.15  # beaches are warmer toned, not truly white/grey


def _to_reflectance(da: DataArray) -> DataArray:
    """Convert raw Collection 2 SR DN to reflectance, clipped to valid range."""
    return (da * LANDSAT_SCALE + LANDSAT_OFFSET).clip(0.0, 1.0)


def mask_blue_white_cloud(
    ds: Dataset,
    nodata_value: int = 0,
) -> Dataset:
    """Mask hard white cloud missed by CFMask using spectral indices.

    Detects bright, spectrally flat (white/grey) pixels via blue
    reflectance and a visible-band whiteness index. Operates in
    reflectance space; output values remain unscaled DN.
    QA bands are preserved unchanged.

    Args:
        ds: Dataset with unscaled Collection 2 SR bands and QA bands.

    Returns:
        New dataset. Masked spectral pixels set to nodata_value. QA unchanged.
    """
    spectral_bands = [b for b in ds.data_vars if b not in qa_bands]
    blue = _to_reflectance(ds["blue"])
    green = _to_reflectance(ds["green"])
    red = _to_reflectance(ds["red"])

    mean_vis = (blue + green + red) / 3.0
    whiteness = (abs(blue - mean_vis) + abs(green - mean_vis) + abs(red - mean_vis)) / mean_vis.where(mean_vis != 0)

    cloud_mask = (blue > _CLOUD_BLUE_MIN) & (whiteness < _CLOUD_WHITENESS_MAX)

    if not cloud_mask.any():
        return ds

    masked = {band: ds[band].where(~cloud_mask, other=nodata_value) for band in spectral_bands}
    return ds.assign(masked)


def mask_nodata_clouds_saturated(
    ds: Dataset,
    filters: Iterable[tuple[str, int]] | None = None,
    mask_shadow: bool = True,
) -> Dataset:
    # Only valid for LS8 and LS9, but we can still apply
    # it to LS7 data without error, it just won't mask anything.
    """Mask clouds, shadows, fill, and saturated pixels from Landsat data.

    Morphological filters (opening, dilation, etc.) are applied only to the
    cloud/shadow mask so that they do not widen non-cloud artefacts such as
    Landsat 7 SLC-off gaps or sensor saturation holes.

    Args:
        ds: Input dataset containing qa_pixel and optionally qa_radsat.
        filters: Morphological filter sequence applied to the cloud mask only.
        mask_shadow: Whether to include cloud shadow (qa_pixel bit 4).
    """
    ds = mask_nodata(ds)

    ds = mask_qa_pixel(ds, filters=filters, mask_shadow=mask_shadow)

    ds = mask_saturated(ds)

    ds = mask_blue_white_cloud(ds)

    # return erase_bad(ds, combined_mask)
    # Performance seems fine using this method (compared to erase_bad), but could be checked more closely.
    return ds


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
        mask_clouds_kwargs: dict,
    ) -> None:
        """Create a GeoMAD processor.

        Args:
            year: Year being processed, for the STAC datetime.
            min_timesteps: Fewest timesteps to process, else InsufficientScenesError is raised.
            geomad_options: Keyword arguments for datacube_compute.geomedian_with_mads.
            drop_vars: Variables to drop after cloud masking, e.g. the QA bands.
            mask_clouds_kwargs: Keyword arguments for mask_nodata_clouds_saturated.
        """
        super().__init__()
        self.year = year
        self.min_timesteps = min_timesteps
        self.geomad_options = geomad_options
        self.drop_vars = drop_vars
        self.mask_kwargs = mask_clouds_kwargs

    def process(self, ds: Dataset) -> Dataset:
        """Mask clouds, then compute the GeoMAD and load it before writing."""
        if ds.time.size < self.min_timesteps:
            raise InsufficientScenesError(f"{ds.time.size} is less than {self.min_timesteps} timesteps")

        ds = mask_nodata_clouds_saturated(ds, **self.mask_kwargs)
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
        catalog=USGS_CATALOG,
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
    product_owner: str | None,
    overwrite: bool,
    decimated: bool,
    integration_test: bool,
    mask_shadow: bool,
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
        f"overwrite={overwrite} decimated={decimated} mask_shadow={mask_shadow} geomad_threads={geomad_threads}",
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
    owner = owner_for_region(region, product_owner)

    if integration_test:
        search_kwargs["max_items"] = 4  # Only need 3 but these get merged on solar day.
        n_workers, threads_per_worker, memory_limit = 1, 1, "1GB"

    configure_s3_access_profile()  # Access must be configured here for Dask.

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
        catalog=USGS_CATALOG,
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
        mask_clouds_kwargs={
            # Opening(3) removes isolated 1-3 pixel false cloud flags. These should not be dilated.
            # Dilation(3) grows remaining cloud masks by 3 pixels to catch haze/edges
            "filters": [("opening", 3), ("dilation", 5), ("erosion", 2)],
            "mask_shadow": mask_shadow,
        },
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
