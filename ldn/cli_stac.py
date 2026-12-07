from typing import Annotated, Literal

import typer

from ldn.stac import write_collection, write_index
from ldn.utils import (
    GEOMAD_VERSION,
    LULC_VERSION,
    MODEL_VERSION,
    SENSOR,
    version_for_dataset,
)

stac_app = typer.Typer()


@stac_app.command()
def create_collection(
    dataset: Annotated[Literal["geomad", "lulc"], typer.Option(help="Dataset name, e.g. 'geomad' or 'lulc'.")],
    single_region: Annotated[
        bool, typer.Option(help="Whether to create a single-region collection (e.g. for Pacific only).")
    ],
    bucket: Annotated[str, typer.Option(help="S3 bucket to read the data from and write the collection JSON to.")],
    url_root: Annotated[
        str | None,
        typer.Option(
            help="Optional URL root e.g. for a STAC API.",
        ),
    ] = None,
    sensor: Annotated[str, typer.Option(help="Sensor name, e.g. 'ls' for Landsat.")] = SENSOR,
    geomad_version: Annotated[
        str, typer.Option(help="Version of the GeoMAD data to use for calculating extents, e.g. '0-0-1'.")
    ] = GEOMAD_VERSION,
    lulc_version: Annotated[
        str, typer.Option(help="Version of the LULC data to use for calculating extents, e.g. '0-0-1'.")
    ] = LULC_VERSION,
    model_version: Annotated[
        str, typer.Option(help="Version of the model the LULC data was classified with, linked from the collection.")
    ] = MODEL_VERSION,
    product_owner: Annotated[
        str | None,
        typer.Option(
            help="Must be set if single_region.",
        ),
    ] = None,
) -> None:
    """Write a dataset's STAC collection JSON, made from a version's STAC-Geoparquet index.

    It links to that index, and for LULC to the model's STAC item in the same bucket.
    """
    version = version_for_dataset(dataset, geomad_version, lulc_version)
    write_collection(dataset, version, bucket, single_region, product_owner, url_root, model_version, sensor)


@stac_app.command(name="index")
def index_to_stac_geoparquet(
    dataset: Literal["geomad", "lulc"] = typer.Option(..., help="Dataset type to index: 'geomad', or 'lulc'."),
    geomad_version: str = typer.Option(GEOMAD_VERSION, help="Version string for GeoMAD dataset."),
    lulc_version: str = typer.Option(LULC_VERSION, help="Version string for LULC dataset."),
    bucket: str = typer.Option(..., help="S3 bucket to read the STAC items from and write the index to."),
    product_owner: str | None = typer.Option(None, help="Required if single_region is True."),
    single_region: bool = typer.Option(
        ...,
        help="Whether to use the single region prefix (e.g. 'dep_ls_geomad') or the generic prefix (e.g. 'ls_geomad').",
    ),
    sensor: str = typer.Option(SENSOR, help="Sensor name, e.g. 'ls' for Landsat."),
) -> None:
    """Write a dataset version's STAC-Geoparquet index from its STAC items, for one region or both."""
    version = version_for_dataset(dataset, geomad_version, lulc_version)
    write_index(dataset, version, bucket, single_region, product_owner, sensor)
