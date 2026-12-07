from typing import Annotated

import typer

from ldn.cli_options import Bucket, Dataset, GeomadVersion, LulcVersion, ProductOwner, Sensor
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
    dataset: Dataset,
    single_region: Annotated[bool, typer.Option(help="Make a single region collection (e.g. 'dep_ls_geomad').")],
    bucket: Bucket,
    url_root: Annotated[str | None, typer.Option(help="URL root of the STAC API that serves the collection.")] = None,
    sensor: Sensor = SENSOR,
    geomad_version: GeomadVersion = GEOMAD_VERSION,
    lulc_version: LulcVersion = LULC_VERSION,
    model_version: Annotated[
        str, typer.Option(help="Version of the model the LULC was classified with, linked from the collection.")
    ] = MODEL_VERSION,
    product_owner: ProductOwner = None,
) -> None:
    """Write a dataset's STAC collection JSON, made from a version's STAC-Geoparquet index.

    It links to that index, and for LULC to the model's STAC item in the same bucket.
    """
    version = version_for_dataset(dataset, geomad_version, lulc_version)
    write_collection(dataset, version, bucket, single_region, product_owner, url_root, model_version, sensor)


@stac_app.command(name="index")
def index_to_stac_geoparquet(
    dataset: Dataset,
    bucket: Bucket,
    single_region: Annotated[
        bool, typer.Option(help="Index one owner's items (e.g. 'dep_ls_geomad'), not both regions' ('ls_geomad').")
    ],
    geomad_version: GeomadVersion = GEOMAD_VERSION,
    lulc_version: LulcVersion = LULC_VERSION,
    product_owner: ProductOwner = None,
    sensor: Sensor = SENSOR,
) -> None:
    """Write a dataset version's STAC-Geoparquet index from its STAC items, for one region or both."""
    version = version_for_dataset(dataset, geomad_version, lulc_version)
    write_index(dataset, version, bucket, single_region, product_owner, sensor)
