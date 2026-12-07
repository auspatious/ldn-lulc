"""The AWS task that GeoMAD and LULC share: S3 item paths, writers, STAC creation and writing."""

import logging
import os
import sys
from collections.abc import Callable
from typing import Literal

import xarray as xr
from dask.distributed import Client as DaskClient
from dask.distributed import KilledWorker
from dep_tools.aws import object_exists
from dep_tools.exceptions import EmptyCollectionError
from dep_tools.loaders import StacLoader
from dep_tools.namers import S3ItemPath
from dep_tools.processors import Processor
from dep_tools.searchers import Searcher
from dep_tools.stac_utils import StacCreator, write_thumbnail
from dep_tools.task import AreaTask
from dep_tools.utils import join_path_or_url
from dep_tools.writers import AwsDsCogWriter, AwsStacWriter
from odc.geo.geobox import GeoBox
from pystac import Item, ItemCollection

from ldn.grids import get_gridspec
from ldn.stac import set_asset_titles, set_collection, stac_providers, visualisation_link
from ldn.utils import LdnError, get_public_url_base, is_bucket_source_coop

logger = logging.getLogger(__name__)

# Exit codes the Argo workflows act on.
EXIT_OOM = 42  # A Dask worker was killed: retry with more resources.
EXIT_SKIP = 43  # Nothing to process (e.g. too few scenes): expected, so don't retry.


class SkipTask(LdnError):
    """Raised when a tile has nothing to process, so it's skipped (EXIT_SKIP) rather than failed."""


# This is needed to support Source.Coop prefix.
# PrefixedS3ItemPath needs the key_prefix thing for Source.Coop.
class PrefixedS3ItemPath(S3ItemPath):
    def __init__(self, key_prefix: str | None = None, **kwargs):
        super().__init__(**kwargs)
        self.key_prefix = key_prefix.strip("/") if key_prefix else None

    def path(self, item_id, asset_name=None, ext=".tif", absolute=False) -> str:
        relative_path = super().path(item_id, asset_name=asset_name, ext=ext, absolute=False)
        if self.key_prefix:
            relative_path = f"{self.key_prefix}/{relative_path}"
        return (
            join_path_or_url(self.full_path_prefix, relative_path)
            if absolute and self.full_path_prefix is not None
            else relative_path
        )


# Set in the Docker image (see the Dockerfile), and locally in .env.
PROVENANCE_ENV_VARS = ["IMAGE_TAG", "COMMIT", "IMAGE_REPO"]


# A shared function to create tasks for Geomad and Classification.
def build_pipeline_components(
    tile_id_tuple: tuple[int, int],
    year: str,
    version: str,
    bucket: str,
    owner: str,
    dataset_id: Literal["geomad", "lulc"],
    source_coop_prefix: str | None,
    overwrite: bool,
    collection_url_root: str,
    sensor: str,
) -> tuple[PrefixedS3ItemPath, StacCreator, AwsDsCogWriter] | None:
    """Build shared pipeline components for GeoMAD and classify tasks.

    Returns None if the item already exists and overwrite is False.

    Raises:
        LdnError: If any of PROVENANCE_ENV_VARS isn't set.
    """
    # dep-tools records these in each STAC item's processing:software and processing:version.
    if missing := [name for name in PROVENANCE_ENV_VARS if not os.environ.get(name)]:
        raise LdnError(
            f"{', '.join(missing)} not set, so the STAC items wouldn't record the code that made them. The Docker "
            "image sets them. Locally, set them in .env (see .env.example)."
        )
    full_path_prefix = get_public_url_base(bucket)

    itempath = PrefixedS3ItemPath(
        key_prefix=source_coop_prefix,
        prefix=owner,
        bucket=bucket,
        sensor=sensor,
        dataset_id=dataset_id,
        version=version,
        time=year,
        full_path_prefix=full_path_prefix,
    )
    stac_document = itempath.stac_path(tile_id_tuple, absolute=True)
    stac_key = itempath.stac_path(tile_id_tuple, absolute=False)

    logger.info(f"Checking if item exists at {stac_document} with overwrite={overwrite}")
    if not overwrite and object_exists(bucket, stac_key):
        logger.info(f"Skipping because item already exists at {stac_document};")
        return None
    logger.info("Either item does not exist or overwrite is True, proceeding with processing.")

    # Items use the projection and raster extensions at v1.1.0, not their latest versions, because rio-stac (used by
    # StacCreator) hard-codes them: https://github.com/developmentseed/rio-stac/issues/64
    stac_creator = StacCreator(
        collection_url_root=collection_url_root,
        itempath=itempath,
        with_raster=True,
        providers=[provider.to_dict() for provider in stac_providers(dataset_id, is_bucket_source_coop(bucket))],
    )
    writer = AwsDsCogWriter(itempath, write_multithreaded=True)

    return itempath, stac_creator, writer


# Shared by both GeoMAD creation and LULC classification tasks.
class AwsStacTask(AreaTask):
    """Area task with search + STAC creation/writing for AWS workflows."""

    def __init__(
        self,
        itempath: PrefixedS3ItemPath,
        id: tuple[int, int],
        area: GeoBox,
        searcher: Searcher,
        loader: StacLoader,
        processor: Processor,
        writer: AwsDsCogWriter,
        stac_creator: StacCreator,
        update_item: Callable[[Item], None] | None = None,
        collection: tuple[str, str] | None = None,
        thumbnail: Callable[[xr.Dataset], xr.DataArray] | None = None,
        used_items: Callable[[ItemCollection], list[Item]] | None = None,
        logger: logging.Logger = logger,
    ):
        super().__init__(id, area, loader, processor, writer, logger)
        self.id = id
        self.searcher = searcher
        self.update_item = update_item
        self.collection = collection
        self.thumbnail = thumbnail
        self.itempath = itempath
        self.used_items = used_items
        self.stac_creator = stac_creator
        self.stac_writer = AwsStacWriter(itempath)

    def run(self):
        items = self.searcher.search(self.area)
        logger.info(f"Found {len(items)} items for this tile/year")
        input_data = self.loader.load(items, self.area)
        logger.info(f"Loaded {len(input_data.time.values)} items for this tile/year")

        output_data = self.processor.process(input_data)
        paths = self.writer.write(output_data, self.id)

        # Lineage: the input items used (Landsat scenes for GeoMAD, GeoMAD items for LULC), written by dep-tools as a
        # stac-geoparquet source-items asset. Only the processor knows which items it used. dep-tools also adds the
        # processing extension fields (from the IMAGE_TAG, COMMIT and IMAGE_REPO env vars) and the antimeridian-safe
        # bbox and geometry.
        used = items if self.used_items is None else self.used_items(items)
        # The writer records each COG's file info and raster info, so the COGs aren't read back from S3.
        stac_item = self.stac_creator.process(
            output_data,
            self.id,
            source_items=used,
            file_info=self.writer.file_info,
            raster_info=self.writer.raster_info,
            sample_cog_bytes=self.writer.sample_cog_bytes,
        )
        if self.thumbnail is not None:
            stac_item.add_asset("thumbnail", write_thumbnail(self.thumbnail(output_data), self.itempath, self.id))
        set_asset_titles(stac_item)
        if self.collection is not None:
            set_collection(stac_item, *self.collection)
        stac_item.add_link(visualisation_link())
        if self.update_item is not None:
            self.update_item(stac_item)
        self.stac_writer.write(stac_item, self.id)

        return paths


def task_geobox(
    region: Literal["pacific", "non-pacific"], tile_id: tuple[int, int], decimated: bool, integration_test: bool
) -> GeoBox:
    """The tile's geobox: 10 times coarser if decimated, or a 5 x 5 pixel corner for integration tests.

    Args:
        region: The tile's grid region.
        tile_id: The tile's (x, y) index in the grid.
        decimated: Use a 10 times lower resolution, for testing.
        integration_test: Use a 5 x 5 pixel corner, for fast tests.

    Returns:
        The geobox to process.
    """
    geobox = get_gridspec(region).tile_geobox(tile_id)
    if decimated:
        logger.warning("Warning, using decimated (low resolution) for testing purposes.")
        geobox = geobox.zoom_out(10)
    if integration_test:
        logger.warning("Integration test mode: using 5x5 pixel geobox for very fast processing.")
        geobox = geobox[0:5, 0:5]
    return geobox


def run_task(task: AwsStacTask, n_workers: int, threads_per_worker: int, memory_limit: str) -> None:
    """Run a task on a local Dask cluster, exiting with EXIT_SKIP or EXIT_OOM for the workflow to act on.

    Args:
        task: The GeoMAD or LULC task for a tile and year.
        n_workers: Dask workers.
        threads_per_worker: Threads per Dask worker.
        memory_limit: Memory limit per Dask worker, e.g. "10GB".
    """
    logger.info(
        f"Dask config: n_workers={n_workers}, threads_per_worker={threads_per_worker}, memory_limit={memory_limit}"
    )
    try:
        with DaskClient(n_workers=n_workers, threads_per_worker=threads_per_worker, memory_limit=memory_limit):
            paths = task.run()
        logger.info(f"Completed processing. Wrote {len(paths)} files.")
    except (EmptyCollectionError, SkipTask):
        logger.exception("Nothing to process for this tile and year")
        sys.exit(EXIT_SKIP)
    except KilledWorker:
        logger.exception("A Dask worker was killed")
        sys.exit(EXIT_OOM)
    except Exception:
        logger.exception("Failed to process with error")
        raise  # Exits 1 with the full traceback.
