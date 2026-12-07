from typing import Annotated, Literal

import typer

from ldn.cli_options import (
    GeomadBucket,
    GeomadVersion,
    OutputBucket,
    Overwrite,
    Region,
    Sensor,
    SingleRegionGeomad,
    TileId,
    Version,
    Year,
)
from ldn.training_data import run_training_data_task
from ldn.utils import GEOMAD_VERSION, SENSOR, TRAINING_DATA_VERSION

training_app = typer.Typer()


@training_app.command()
def generate_training_data(
    tile_id: TileId,
    year: Year,
    region: Region,
    geomad_bucket: GeomadBucket,
    output_bucket: OutputBucket,
    # TODO: Refactor so country data doesn't need to be passed. Not sure how.
    country_name: Annotated[str, typer.Option(help="Country name, e.g. 'Fiji'.")],
    country_code: Annotated[str, typer.Option(help="Country ISO3 code, e.g. 'FJI'.")],
    single_region_geomad: SingleRegionGeomad,
    version: Version = TRAINING_DATA_VERSION,
    geomad_version: GeomadVersion = GEOMAD_VERSION,
    n: Annotated[
        int, typer.Option(help="Sample points shared between classes by area, before CLASS_SAMPLE_N_RANGE clips each.")
    ] = 2100,
    overwrite: Overwrite = False,
    product_owner_geomad: Annotated[
        str | None, typer.Option(help="Owner prefix of the GeoMAD (e.g. 'dep') instead of the region's.")
    ] = None,
    sensor: Sensor = SENSOR,
    split: Annotated[
        Literal["train", "test"],
        typer.Option(help="'test' makes the frozen held-out test set (TEST_TILES) instead of training data."),
    ] = "train",
) -> None:
    """Make LULC training or test samples for a tile and year, where the source LULC products agree.

    They're written to the region's LULC folder in the output bucket, like its LULC items: 'dep_ls_lulc' for the
    Pacific, 'ci_ls_lulc' for non-Pacific.
    """
    run_training_data_task(
        tile_id=tile_id,
        year=year,
        region=region,
        training_data_version=version,
        geomad_version=geomad_version,
        geomad_bucket=geomad_bucket,
        output_bucket=output_bucket,
        country_name=country_name,
        country_code=country_code,
        n=n,
        overwrite=overwrite,
        product_owner_geomad=product_owner_geomad,
        single_region_geomad=single_region_geomad,
        sensor=sensor,
        split=split,
    )
