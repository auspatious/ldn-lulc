"""Options shared by the CLI commands, so each has one name, type and help text.

Defaults that differ between commands (e.g. the version, or Dask sizes) are given where the option is used.
"""

from typing import Annotated, Literal

import typer

from ldn.utils import FIRST_YEAR, LAST_YEAR


def _check_year(year: str) -> str:
    """Raise if the year isn't one the products cover."""
    if not FIRST_YEAR <= int(year) <= LAST_YEAR:
        raise typer.BadParameter(f"Must be from {FIRST_YEAR} to {LAST_YEAR}.")
    return year


TileId = Annotated[str, typer.Option(help="Grid tile ID, e.g. '066_021'.")]
Year = Annotated[str, typer.Option(help=f"Year, {FIRST_YEAR} to {LAST_YEAR}.", callback=_check_year)]
Region = Annotated[Literal["pacific", "non-pacific"], typer.Option(help="The tile's grid region.")]
Dataset = Annotated[Literal["geomad", "lulc"], typer.Option(help="Dataset.")]

Version = Annotated[str, typer.Option(help="Version of the data to write, e.g. '0-3-0'.")]
GeomadVersion = Annotated[str, typer.Option(help="Version of the GeoMAD to read, e.g. '0-3-0'.")]
LulcVersion = Annotated[str, typer.Option(help="Version of the LULC to read, e.g. '0-2-2'.")]

OutputBucket = Annotated[str, typer.Option(help="S3 bucket to write to.")]
GeomadBucket = Annotated[str, typer.Option(help="S3 bucket to read the GeoMAD from.")]
Bucket = Annotated[str, typer.Option(help="S3 bucket to read from and write to.")]
ProductOwner = Annotated[
    str | None, typer.Option(help="Owner prefix (e.g. 'dep') instead of the region's ('dep' or 'ci').")
]
SingleRegionGeomad = Annotated[
    bool,
    typer.Option(
        help="Read GeoMAD from the owner's single region index (e.g. 'dep_ls_geomad'), not the many-region index "
        "(e.g. 'ls_geomad', as on Source.Coop)."
    ),
]

Overwrite = Annotated[bool, typer.Option(help="Overwrite existing outputs.")]
Decimated = Annotated[bool, typer.Option(help="Process at 10 times lower resolution, for testing.")]
IntegrationTest = Annotated[bool, typer.Option(help="Process a 5 x 5 pixel corner with one Dask worker, for tests.")]
Sensor = Annotated[str, typer.Option(help="Sensor, e.g. 'ls' for Landsat.")]
CollectionUrlRoot = Annotated[
    str | None,
    typer.Option(
        help="Collection URL root for the items' collection links, e.g. "
        "'https://stac.digitalearthpacific.org/collections'. Defaults to the bucket's."
    ),
]

MemoryLimit = Annotated[str, typer.Option(help="Memory limit per Dask worker.")]
NWorkers = Annotated[int, typer.Option(help="Dask workers.")]
ThreadsPerWorker = Annotated[int, typer.Option(help="Threads per Dask worker.")]
XyChunkSize = Annotated[int, typer.Option(help="Dask chunk size in pixels, in x and y.")]
