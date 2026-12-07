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
    single_region_output: Annotated[
        bool,
        typer.Option(
            help="Write to the owner's single region folder (e.g. 'dep_ls_lulc'), not the many-region one ('ls_lulc')."
        ),
    ],
    version: Version = TRAINING_DATA_VERSION,
    geomad_version: GeomadVersion = GEOMAD_VERSION,
    n: Annotated[
        int, typer.Option(help="Sample points shared between classes by area, before CLASS_SAMPLE_N_RANGE clips each.")
    ] = 2100,
    overwrite: Overwrite = False,
    product_owner_geomad: Annotated[
        str | None, typer.Option(help="Owner prefix of the GeoMAD (e.g. 'dep') instead of the region's.")
    ] = None,
    product_owner_output: Annotated[
        str | None, typer.Option(help="Owner prefix of the output (e.g. 'dep') instead of the region's.")
    ] = None,
    sensor: Sensor = SENSOR,
    split: Annotated[
        Literal["train", "test"],
        typer.Option(help="'test' makes the frozen held-out test set (TEST_TILES) instead of training data."),
    ] = "train",
) -> None:
    """Make LULC training or test samples for a tile and year, where the source LULC products agree."""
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
        product_owner_output=product_owner_output,
        single_region_geomad=single_region_geomad,
        single_region_output=single_region_output,
        sensor=sensor,
        split=split,
    )
