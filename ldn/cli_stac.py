from typing import Annotated

import typer

from ldn.cli_options import Bucket, Dataset, GeomadVersion, LulcVersion, Sensor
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
    bucket: Bucket,
    url_root: Annotated[str | None, typer.Option(help="URL root of the STAC API that serves the collection.")] = None,
    sensor: Sensor = SENSOR,
    geomad_version: GeomadVersion = GEOMAD_VERSION,
    lulc_version: LulcVersion = LULC_VERSION,
    model_version: Annotated[
        str, typer.Option(help="Version of the model the LULC was classified with, linked from the collection.")
    ] = MODEL_VERSION,
) -> None:
    """Write the bucket's STAC collection JSON of a dataset, to its collection folder, from a version's index.

    It links to that index, and for LULC to the model's STAC item in the same bucket.
    """
    version = version_for_dataset(dataset, geomad_version, lulc_version)
    write_collection(dataset, version, bucket, url_root, model_version, sensor)


@stac_app.command(name="index")
def index_to_stac_geoparquet(
    dataset: Dataset,
    bucket: Bucket,
    geomad_version: GeomadVersion = GEOMAD_VERSION,
    lulc_version: LulcVersion = LULC_VERSION,
    sensor: Sensor = SENSOR,
) -> None:
    """Write a dataset version's STAC-Geoparquet index of every item in the bucket, to its collection folder."""
    version = version_for_dataset(dataset, geomad_version, lulc_version)
    write_index(dataset, version, bucket, sensor)
