from typing import Annotated

import typer

from ldn.cli_options import (
    CollectionUrlRoot,
    Decimated,
    IntegrationTest,
    MemoryLimit,
    NWorkers,
    OutputBucket,
    Overwrite,
    ProductOwner,
    Region,
    Sensor,
    ThreadsPerWorker,
    TileId,
    Version,
    XyChunkSize,
    Year,
)
from ldn.geomad import run_geomad_task
from ldn.utils import GEOMAD_VERSION, LS7_YEAR_THRESHOLD, SENSOR

geomad_app = typer.Typer()


@geomad_app.command()
def run(
    tile_id: TileId,
    year: Year,
    region: Region,
    output_bucket: OutputBucket,
    version: Version = GEOMAD_VERSION,
    product_owner: ProductOwner = None,
    overwrite: Overwrite = False,
    decimated: Decimated = False,
    integration_test: IntegrationTest = False,
    mask_shadow: Annotated[bool, typer.Option(help="Mask cloud shadows.")] = True,
    ls7_buffer_years: Annotated[
        int,
        typer.Option(help=f"For Landsat 7 era years (<={LS7_YEAR_THRESHOLD}), search this many years either side."),
    ] = 1,
    memory_limit: MemoryLimit = "10GB",
    n_workers: NWorkers = 2,
    threads_per_worker: ThreadsPerWorker = 16,
    xy_chunk_size: XyChunkSize = 2048,
    geomad_threads: Annotated[int, typer.Option(help="Threads for the geomedian calculation.")] = 10,
    collection_url_root: CollectionUrlRoot = None,
    sensor: Sensor = SENSOR,
) -> None:
    """Make the GeoMAD for a tile and year from Landsat, and write its COGs and STAC item.

    Searches USGS STAC for Landsat scenes covering the tile, masks clouds, and computes the geometric median and median
    absolute deviations. Tier 2 scenes are added when there are too few tier 1 scenes, and Landsat 7 era years
    (<= LS7_YEAR_THRESHOLD) also search the years either side (--ls7-buffer-years).
    """
    run_geomad_task(
        tile_id=tile_id,
        year=year,
        version=version,
        region=region,
        output_bucket=output_bucket,
        product_owner=product_owner,
        overwrite=overwrite,
        decimated=decimated,
        integration_test=integration_test,
        mask_shadow=mask_shadow,
        ls7_buffer_years=ls7_buffer_years,
        memory_limit=memory_limit,
        n_workers=n_workers,
        threads_per_worker=threads_per_worker,
        xy_chunk_size=xy_chunk_size,
        geomad_threads=geomad_threads,
        collection_url_root=collection_url_root,
        sensor=sensor,
    )
