import json
import logging
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import Annotated, Literal

import rustac
import typer
from rustac import write_sync

from ldn import get_version
from ldn.aws import get_credential_provider, s3_client
from ldn.cli_collection import collection_app
from ldn.cli_geomad import geomad_app
from ldn.cli_grid import cli_grid_app
from ldn.grids import get_grid_tiles
from ldn.lulc import run_classify_task
from ldn.raster import PrefixedS3ItemPath
from ldn.training_data import cli_training_app
from ldn.utils import (
    GEOMAD_VERSION,
    LULC_VERSION,
    SENSOR,
    SOURCE_COOP_BUCKET,
    LdnError,
    build_prefix,
    get_public_url_base,
    get_stac_geoparquet_key,
    get_stac_geoparquet_url,
    is_bucket_source_coop,
    owner_for_region,
    parse_tile_id,
    parse_years,
    source_coop_prefix,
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
app.add_typer(cli_grid_app, name="grid", help="Commands for working with the ODC Geo Grid.")
classify_app = typer.Typer()
classify_app.command("run")(run_classify_task)
app.add_typer(classify_app, name="lulc", help="Commands for LULC classification.")
app.add_typer(cli_training_app, name="training", help="Commands for generating training data.")
app.add_typer(geomad_app, name="geomad", help="Commands for working with GeoMAD.")
app.add_typer(collection_app, name="collection", help="Commands for working with STAC Collections and indexes.")


# Work for version and --version
@app.command()
def version() -> None:
    """Echo the version of the software."""

    version = get_version()
    logger.info(version)

    return


def _find_stac_items_s3(
    bucket: str,
    prefix: str,
) -> list[str]:
    """List S3 keys ending in suffix under bucket/prefix.

    Args:
        bucket: S3 bucket name.
        prefix: Key prefix to search under.

    Returns:
        List of S3 keys (no bucket or prefix) that match.
    """
    suffix = ".stac-item.json"
    chunk_size = 200
    paginator = s3_client.get_paginator("list_objects_v2")

    matches: list[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, PaginationConfig={"PageSize": chunk_size}):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(suffix):
                matches.append(key)

    return matches


def _find_existing_tasks(
    input_tasks: list[dict],
    version: str,
    dataset_id: Literal["geomad", "lulc"],
    bucket: str,
    sensor: str,
):
    """Check which tasks already have outputs using S3 listing.

    Lists all STAC items under each task region's owner prefix and returns
    a set of (id, year) tuples for tasks whose output already exists.
    """
    existing_keys: set[str] = set()
    for owner in {owner_for_region(task["region"]) for task in input_tasks}:
        s3_prefix = f"{build_prefix(bucket, owner, sensor, dataset_id, version)}/"
        logger.info(f"Finding STAC items under prefix: {s3_prefix}")
        existing_keys |= set(_find_stac_items_s3(bucket, s3_prefix))
    logger.info(
        f"Found {len(existing_keys)} existing STAC items in S3 (this value may be more than how many are going to be "
        f"processed because of input parameters to print-tasks)."
    )

    sc_prefix = source_coop_prefix(dataset_id) if is_bucket_source_coop(bucket) else None
    existing_tasks: set[tuple[str, str]] = set()
    for task in input_tasks:
        itempath = PrefixedS3ItemPath(
            key_prefix=sc_prefix,
            prefix=owner_for_region(task["region"]),
            bucket=bucket,
            sensor=sensor,
            dataset_id=dataset_id,
            version=version,
            time=task["year"],
            full_path_prefix=get_public_url_base(bucket),
        )
        if itempath.stac_path(parse_tile_id(task["id"]), absolute=False) in existing_keys:
            existing_tasks.add((task["id"], task["year"]))

    return existing_tasks


@app.command()
def print_tasks(
    years: Annotated[str, typer.Option()],
    region: Annotated[Literal["all", "pacific", "non-pacific"], typer.Option()] = "all",
    dataset: Annotated[Literal["geomad", "lulc"], typer.Option(help="Dataset name.")] = "geomad",
    geomad_version: Annotated[str, typer.Option(help="Version string for GeoMAD dataset.")] = GEOMAD_VERSION,
    lulc_version: Annotated[str, typer.Option(help="Version string for LULC dataset.")] = LULC_VERSION,
    bucket: Annotated[str, typer.Option(help="S3 bucket for data.")] = SOURCE_COOP_BUCKET,
    overwrite: Annotated[bool, typer.Option(help="If true, skip filtering existing outputs.")] = False,
    sensor: Annotated[str, typer.Option(help="Sensor name, e.g. 'ls' for Landsat.")] = SENSOR,
) -> None:
    """Print tasks for given years, optionally filtering out those with existing outputs."""
    logger.info(f"Generating tasks for years: {years} and region: {region}")
    years_list = parse_years(years)
    tiles = get_grid_tiles(format="list", grids=region, overwrite=False)
    logger.info(f"Number of tasks: {len(years_list) * len(tiles)} (years: {len(years_list)}, tiles: {len(tiles)})")

    input_tasks = []
    for year in years_list:
        for tile in tiles:
            input_tasks.append(
                {
                    "id": "_".join(str(i) for i in tile[0]),
                    "year": year,
                    "region": tile[1],
                }
            )

    # Filter out tasks whose output already exists in S3
    if not overwrite:
        version = version_for_dataset(dataset, geomad_version, lulc_version)
        existing = _find_existing_tasks(
            input_tasks,
            version,
            dataset,
            bucket,
            sensor,
        )
        before_count = len(input_tasks)
        input_tasks = [t for t in input_tasks if (t["id"], t["year"]) not in existing]
        logger.info(f"Filtered: {before_count - len(input_tasks)} already exist, {len(input_tasks)} remaining.")
    else:
        logger.info("Overwrite enabled, skipping existence check.")

    tasks_json_str = json.dumps(input_tasks, separators=(",", ":"))
    sys.stdout.write(tasks_json_str)
    logger.info(f"{len(input_tasks)} tasks output for years: {years} and region: {region}.")
    return


def _load_stac_docs(bucket: str, keys: list[str]) -> list[dict]:
    """Load STAC item JSON documents from S3 concurrently.

    Args:
        bucket: S3 bucket name.
        keys: S3 object keys to load.

    Returns:
        List of parsed STAC item dictionaries, in the same order as keys.
    """

    def fetch(key: str) -> dict:
        """Download and parse one STAC item."""
        return json.loads(s3_client.get_object(Bucket=bucket, Key=key)["Body"].read())

    # 10 threads to match the shared boto3 client's connection pool (botocore's default max_pool_connections).
    with ThreadPoolExecutor(max_workers=10) as executor:
        return list(executor.map(fetch, keys))


@app.command()
def index_to_stac_geoparquet(
    dataset: Literal["geomad", "lulc"] = typer.Option(..., help="Dataset type to index: 'geomad', or 'lulc'."),
    region: Literal["pacific", "non-pacific"] = typer.Option(
        ..., help="Region to index. Each region has its own index, under its owner's prefix (e.g. 'dep_ls_geomad')."
    ),
    geomad_version: str = typer.Option(GEOMAD_VERSION, help="Version string for GeoMAD dataset."),
    lulc_version: str = typer.Option(LULC_VERSION, help="Version string for LULC dataset."),
    bucket: Annotated[str, typer.Option(help="S3 bucket for data.")] = SOURCE_COOP_BUCKET,
    sensor: str = typer.Option(SENSOR, help="Sensor name, e.g. 'ls' for Landsat."),
) -> None:
    """Build a STAC-Geoparquet index of a region's STAC items for a dataset version.

    Reads the STAC items under the region's owner prefix (e.g. 'dep_ls_geomad/0-3-0/') and writes the index next to
    them (e.g. 'dep_ls_geomad/0-3-0/dep_ls_geomad.parquet'). To index an existing version, run this on it: its STAC
    items are all that is needed.

    Args:
        dataset: Which dataset to index, e.g. 'geomad' or 'lulc'.
        region: Which region to index, 'pacific' or 'non-pacific'.
        geomad_version: Version string for GeoMAD dataset (used in S3 key paths).
        lulc_version: Version string for LULC dataset (used in S3 key paths).
        bucket: S3 bucket to read from and write to. Defaults to Source.Coop.
        sensor: Sensor name, e.g. 'ls' for Landsat.
    """
    version = version_for_dataset(dataset, geomad_version, lulc_version)
    owner = owner_for_region(region)
    prefix = f"{build_prefix(bucket, owner, sensor, dataset, version)}/"
    parquet_key = get_stac_geoparquet_key(bucket, owner, sensor, dataset, version)

    logger.info(f"Listing STAC items under '{prefix}'")
    keys = _find_stac_items_s3(bucket, prefix)
    if not keys:
        raise LdnError(f"No STAC items found under '{prefix}', cannot build index.")
    logger.info(f"Loading {len(keys)} STAC items")
    docs = _load_stac_docs(bucket, keys)

    store = rustac.store.S3Store(
        bucket, credential_provider=get_credential_provider()
    )  # TODO: Fix type of rustac.store
    url = get_stac_geoparquet_url(bucket, parquet_key)
    logger.info(f"Writing STAC-Geoparquet ({len(docs)} items) to {url}")
    write_sync(parquet_key, docs, store=store)
    logger.info(f"Done. Wrote {len(docs)} items to {url}")


if __name__ == "__main__":
    app()
