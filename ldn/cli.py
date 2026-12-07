import json
import logging
import sys
from typing import Annotated, Literal

import typer

from ldn import get_version
from ldn.cli_geomad import geomad_app
from ldn.cli_grid import grid_app
from ldn.cli_lulc import lulc_app
from ldn.cli_stac import stac_app
from ldn.cli_training import training_app
from ldn.tasks import make_tasks
from ldn.utils import (
    GEOMAD_VERSION,
    LULC_VERSION,
    SENSOR,
    parse_years,
    version_for_dataset,
)

app = typer.Typer()
logger = logging.getLogger(__name__)

# All files will inherit this logging configuration so we only write once
# Set the default logging level to WARNING to avoid info logs from libraries
logging.basicConfig(
    level=logging.WARNING,  # Package logging level.
    format="%(asctime)s | %(levelname)s | %(module)s | %(name)s:%(funcName)s:%(lineno)d - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stderr,
    force=True,
)
logging.getLogger("ldn").setLevel(logging.INFO)  # Our logging level.

# Add the subcommands
app.add_typer(grid_app, name="grid", help="Commands for working with the ODC Geo Grid.")
app.add_typer(lulc_app, name="lulc", help="Commands for LULC classification.")
app.add_typer(training_app, name="training", help="Commands for generating training data.")
app.add_typer(geomad_app, name="geomad", help="Commands for working with GeoMAD.")
app.add_typer(stac_app, name="stac", help="Commands for making STAC collections and STAC-Geoparquet indexes.")


# Work for version and --version
@app.command()
def version() -> None:
    """Echo the version of the software."""

    version = get_version()
    logger.info(version)

    return


@app.command()
def print_tasks(
    years: Annotated[str, typer.Option()],
    bucket: Annotated[str, typer.Option(help="S3 bucket to check for existing outputs.")],
    region: Annotated[Literal["all", "pacific", "non-pacific"], typer.Option()] = "all",
    dataset: Annotated[Literal["geomad", "lulc"], typer.Option(help="Dataset name.")] = "geomad",
    geomad_version: Annotated[str, typer.Option(help="Version string for GeoMAD dataset.")] = GEOMAD_VERSION,
    lulc_version: Annotated[str, typer.Option(help="Version string for LULC dataset.")] = LULC_VERSION,
    product_owner: Annotated[str | None, typer.Option(help="Override the region-derived owner prefix.")] = None,
    overwrite: Annotated[bool, typer.Option(help="If true, skip filtering existing outputs.")] = False,
    sensor: Annotated[str, typer.Option(help="Sensor name, e.g. 'ls' for Landsat.")] = SENSOR,
) -> None:
    """Print tasks for given years, optionally filtering out those with existing outputs."""
    version = version_for_dataset(dataset, geomad_version, lulc_version)
    input_tasks = make_tasks(parse_years(years), bucket, region, dataset, version, product_owner, overwrite, sensor)
    tasks_json_str = json.dumps(input_tasks, separators=(",", ":"))
    sys.stdout.write(tasks_json_str)
    logger.info(f"{len(input_tasks)} tasks output for years: {years} and region: {region}.")


if __name__ == "__main__":
    app()
