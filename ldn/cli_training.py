from typing import Literal

import typer

from ldn.training_data import run_training_data_task
from ldn.utils import GEOMAD_VERSION, SENSOR, TRAINING_DATA_VERSION

training_app = typer.Typer()


@training_app.command()
def generate_training_data(
    tile_id: str = typer.Option(..., help="Grid tile identifier (e.g. 058_043)"),
    year: str = typer.Option(..., help="Year (e.g. 2020)"),
    region: Literal["pacific", "non-pacific"] = typer.Option(..., help="Region: pacific or non-pacific"),
    training_data_version: str = typer.Option(
        TRAINING_DATA_VERSION, help=f"Version (default: {TRAINING_DATA_VERSION})"
    ),
    geomad_version: str = typer.Option(GEOMAD_VERSION, help=f"Geomad version (default: {GEOMAD_VERSION})"),
    geomad_bucket: str = typer.Option(..., help="S3 bucket for GeoMAD data."),
    output_bucket: str = typer.Option(..., help="S3 bucket for output data."),
    # TODO: Refactor so country data doesn't need to be passed. Not sure how.
    country_name: str = typer.Option(..., help="Country name (e.g. Fiji)"),
    country_code: str = typer.Option(..., help="Country ISO3 code (e.g. FJI)"),
    n: int = typer.Option(
        2100, help="Sample points shared between classes by area, before CLASS_SAMPLE_N_RANGE clips each class"
    ),
    overwrite: bool = typer.Option(False, help="Whether to overwrite existing data in S3"),
    product_owner_geomad: str | None = typer.Option(
        None, help="Override the region's default owner prefix (e.g. 'dep') for the GeoMAD data"
    ),
    product_owner_output: str | None = typer.Option(
        None, help="Override the region's default owner prefix (e.g. 'dep') for the output data"
    ),
    single_region_geomad: bool = typer.Option(
        ...,
        help="Whether to use the single region prefix (e.g. 'dep_ls_geomad') "
        "or the generic prefix (e.g. 'ls_geomad') when accessing GeoMAD data.",
    ),
    single_region_output: bool = typer.Option(
        ...,
        help="Whether to use the single region prefix (e.g. 'dep_ls_lulc') "
        "or the generic prefix (e.g. 'ls_lulc') when writing output training data.",
    ),
    sensor: str = typer.Option(help="Sensor name (e.g. 'ls')", default=SENSOR),
    split: Literal["train", "test"] = typer.Option(
        "train", help="'test' makes the frozen held-out test set (TEST_TILES) instead of training data"
    ),
) -> None:
    """Make LULC training or test samples for a tile and year, where the source LULC products agree."""
    run_training_data_task(
        tile_id=tile_id,
        year=year,
        region=region,
        training_data_version=training_data_version,
        geomad_version=geomad_version,
        geomad_bucket=geomad_bucket,
        output_bucket=output_bucket,
        country_name=country_name,
        country_code=country_code,
        n=n,
        overwrite=overwrite,
        product_owner_geomad=product_owner_geomad,
        product_owner_output=product_owner_output,
        single_region_geomad=single_region_geomad,
        single_region_output=single_region_output,
        sensor=sensor,
        split=split,
    )
