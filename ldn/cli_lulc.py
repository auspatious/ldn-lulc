from typing import Annotated

import typer

from ldn.cli_options import (
    CollectionUrlRoot,
    Decimated,
    GeomadBucket,
    GeomadVersion,
    IntegrationTest,
    MemoryLimit,
    NWorkers,
    OutputBucket,
    Overwrite,
    ProductOwner,
    Region,
    Sensor,
    SingleRegionGeomad,
    ThreadsPerWorker,
    TileId,
    Version,
    XyChunkSize,
    Year,
)
from ldn.lulc import DEFAULT_MODEL_PATH, run_classify_task
from ldn.utils import GEOMAD_VERSION, LULC_NODATA, LULC_VERSION, SENSOR

lulc_app = typer.Typer()


@lulc_app.command()
def run(
    tile_id: TileId,
    year: Year,
    region: Region,
    single_region_geomad: SingleRegionGeomad,
    geomad_bucket: GeomadBucket,
    output_bucket: OutputBucket,
    version: Version = LULC_VERSION,
    geomad_version: GeomadVersion = GEOMAD_VERSION,
    product_owner: ProductOwner = None,
    model_path: Annotated[str, typer.Option(help="Path or URL of the model.")] = DEFAULT_MODEL_PATH,
    decimated: Decimated = False,
    integration_test: IntegrationTest = False,
    overwrite: Overwrite = False,
    probability_threshold: Annotated[
        float, typer.Option(help="Pixels whose most likely class is below this probability (0-100) are nodata.")
    ] = 30.0,
    nodata_value: Annotated[int, typer.Option(help="Nodata value of the classification, 0 to 255.")] = LULC_NODATA,
    memory_limit: MemoryLimit = "10GB",
    n_workers: NWorkers = 2,
    threads_per_worker: ThreadsPerWorker = 4,
    xy_chunk_size: XyChunkSize = 1024,
    sensor: Sensor = SENSOR,
    collection_url_root: CollectionUrlRoot = None,
    gap_fill_years: Annotated[
        int,
        typer.Option(
            help="Fill nodata pixels from the nearest year with data, up to this many years either side. "
            "The year before wins a tie with the year after. 0 disables."
        ),
    ] = 2,
) -> None:
    """Classify LULC for a tile and year from its GeoMAD, and write its COGs and STAC item."""
    run_classify_task(
        tile_id=tile_id,
        year=year,
        region=region,
        single_region_geomad=single_region_geomad,
        geomad_bucket=geomad_bucket,
        output_bucket=output_bucket,
        version=version,
        geomad_version=geomad_version,
        product_owner=product_owner,
        model_path=model_path,
        decimated=decimated,
        integration_test=integration_test,
        overwrite=overwrite,
        probability_threshold=probability_threshold,
        nodata_value=nodata_value,
        memory_limit=memory_limit,
        n_workers=n_workers,
        threads_per_worker=threads_per_worker,
        xy_chunk_size=xy_chunk_size,
        sensor=sensor,
        collection_url_root=collection_url_root,
        gap_fill_years=gap_fill_years,
    )
