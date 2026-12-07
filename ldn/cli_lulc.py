from typing import Annotated, Literal

import typer

from ldn.lulc import DEFAULT_MODEL_PATH, run_classify_task
from ldn.utils import GEOMAD_VERSION, LULC_NODATA, LULC_VERSION, SENSOR

lulc_app = typer.Typer()


@lulc_app.command()
def run(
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
