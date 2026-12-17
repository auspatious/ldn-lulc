import json
import logging
import sys
from typing import Annotated

import typer

from ldn.cli_grid import list_countries
from ldn.cli_options import Bucket, Dataset, Overwrite, Sensor, Year
from ldn.mosaic import mosaic_cog
from ldn.tasks import make_mosaic_tasks
from ldn.utils import SENSOR, parse_years

mosaic_app = typer.Typer()
logger = logging.getLogger(__name__)

MosaicVersion = Annotated[str, typer.Option(help="Version of the dataset to mosaic, e.g. '0-3-0'.")]


@mosaic_app.command()
def print_tasks(
    years: Annotated[str, typer.Option(help="Years, e.g. '2020', '2020,2021' or '2000-2025'.")],
    countries: Annotated[
        str, typer.Option(help="'all', 'pacific', 'non-pacific', or comma-separated ISO codes e.g. 'FJI,TON'.")
    ],
    dataset: Dataset,
    version: MosaicVersion,
    bucket: Bucket,
    overwrite: Overwrite = False,
    sensor: Sensor = SENSOR,
) -> None:
    """Print country and year mosaic tasks, optionally filtering out those with an existing STAC item."""
    if countries in ("all", "pacific", "non-pacific"):
        codes = sorted(set(list_countries(countries).values()))
    else:
        codes = countries.split(",")
    tasks = make_mosaic_tasks(parse_years(years), codes, bucket, dataset, version, overwrite, sensor)
    sys.stdout.write(json.dumps(tasks, separators=(",", ":")))
    logger.info(f"{len(tasks)} mosaic tasks output for years: {years} and countries: {countries}.")


@mosaic_app.command()
def run(
    country: Annotated[str, typer.Option(help="ISO 3166-1 alpha-3 country code, e.g. 'FJI'.")],
    year: Year,
    dataset: Dataset,
    version: MosaicVersion,
    resolution: Annotated[int, typer.Option(help="Output resolution in the grid CRS units (metres).")],
    bucket: Bucket,
    overwrite: Overwrite = False,
    sensor: Sensor = SENSOR,
) -> None:
    """Mosaic a dataset's tiles for one country and year, clipped to the buffered country, and write COGs and a STAC
    item next to the dataset version's index."""
    mosaic_cog(country, year, dataset, version, resolution, bucket, overwrite, sensor)
