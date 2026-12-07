import logging
from typing import Annotated, Literal

import geopandas as gpd
import typer
from dep_tools.grids import COUNTRIES_AND_CODES as DEP_COUNTRIES_AND_CODES

from ldn.grids import get_grid_tiles as _get_grid_tiles
from ldn.utils import ALL_COUNTRIES, NON_DEP_COUNTRIES

grid_app = typer.Typer()
logger = logging.getLogger(__name__)


@grid_app.command()
def get_grid_tiles(
    format: Annotated[Literal["list", "gdf"], typer.Option(help="A list of tiles, or a GeoDataFrame.")] = "list",
    grids: Annotated[Literal["all", "pacific", "non-pacific"], typer.Option(help="Grid region, or 'all'.")] = "all",
    overwrite: Annotated[bool, typer.Option(help="Remake the tiles GeoJSON instead of reading it.")] = False,
) -> gpd.GeoDataFrame | list[tuple[tuple[int, int], str]]:
    """The grid tiles that cover the countries, as (x, y) tile IDs with their region."""
    return _get_grid_tiles(format, grids, overwrite)


@grid_app.command()
def list_countries(
    grids: Annotated[Literal["all", "pacific", "non-pacific"], typer.Option(help="Grid region, or 'all'.")] = "all",
) -> dict:
    """List all unique SIDS and DEP countries as a dict of name: code. Depends on the grid(s) specified."""
    countries = {"all": ALL_COUNTRIES, "non-pacific": NON_DEP_COUNTRIES, "pacific": DEP_COUNTRIES_AND_CODES}[grids]
    countries = dict(sorted(countries.items()))  # Sort by country name
    logger.info(f"{len(countries)} countries in {grids} grid(s): {countries}")
    return countries
