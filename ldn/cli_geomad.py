from typing import Annotated, Literal

import typer

from ldn.geomad import run_geomad_task
from ldn.utils import (
    LS7_YEAR_THRESHOLD,
    SENSOR,
)

geomad_app = typer.Typer()


@geomad_app.command()
def run(
    tile_id: Annotated[str, typer.Option()],
    year: Annotated[str, typer.Option()],
    version: Annotated[str, typer.Option()],
    region: Annotated[Literal["pacific", "non-pacific"], typer.Option()],
    bucket: Annotated[str, typer.Option(help="S3 bucket to write to.")],
    product_owner: Annotated[str | None, typer.Option(help="Override the region-derived owner prefix.")] = None,
    overwrite: Annotated[bool, typer.Option()] = False,
    decimated: Annotated[bool, typer.Option()] = False,
    integration_test: Annotated[bool, typer.Option()] = False,
    mask_shadow: Annotated[
        bool,
        typer.Option(help="True to mask cloud shadows, false to not mask them (leave them in). Defaults to True."),
    ] = True,
    ls7_buffer_years: Annotated[
        int,
        typer.Option(help=f"Temporal buffer for LS7 era (<={LS7_YEAR_THRESHOLD}). E.g. 1 searches year-1 to year+1."),
    ] = 1,
    memory_limit: Annotated[str, typer.Option()] = "10GB",
    n_workers: Annotated[int, typer.Option()] = 2,
    threads_per_worker: Annotated[int, typer.Option()] = 16,
    xy_chunk_size: Annotated[int, typer.Option()] = 2048,
    geomad_threads: Annotated[int, typer.Option()] = 10,
    collection_url_root: Annotated[
        str | None,
        typer.Option(
            help="Override the default collection URL root"
            " e.g for a STAC API like 'https://stac.digitalearthpacific.org/collections'"
        ),
    ] = None,
    sensor: Annotated[str, typer.Option(help="Sensor name, e.g. 'ls'.")] = SENSOR,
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
        bucket=bucket,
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
