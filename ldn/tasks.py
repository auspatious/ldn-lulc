"""The tasks the GeoMAD, LULC and mosaic workflows run, without those already done."""

import logging
from typing import Literal

import obstore
from dep_tools.aws import s3_store

from ldn.grids import get_grid_tiles
from ldn.mosaic import mosaic_key_stem
from ldn.pipeline import PrefixedS3ItemPath
from ldn.utils import (
    BUCKET_REGION,
    SENSOR,
    build_prefix,
    collection_key,
    get_public_url_base,
    is_bucket_source_coop,
    owner_for_region,
    parse_tile_id,
    source_coop_prefix,
)

logger = logging.getLogger(__name__)


def _find_stac_items(bucket: str, prefix: str) -> set[str]:
    """Keys of the STAC items under a prefix in the bucket.

    Args:
        bucket: S3 bucket name.
        prefix: Key prefix to search under.

    Returns:
        S3 keys (no bucket) ending in .stac-item.json.
    """
    store = s3_store(bucket, BUCKET_REGION)
    return {
        meta["path"]
        for batch in obstore.list(store, prefix)
        for meta in batch
        if meta["path"].endswith(".stac-item.json")
    }


def _find_existing_tasks(
    input_tasks: list[dict], version: str, dataset_id: Literal["geomad", "lulc"], bucket: str, sensor: str
) -> set[tuple[str, int]]:
    """The (id, year) of the tasks whose STAC item already exists, found by listing each region's folder.

    Args:
        input_tasks: Tasks as {'id': 'x_y', 'year': year, 'region': region} dicts.
        version: The dataset version.
        dataset_id: 'geomad' or 'lulc'.
        bucket: S3 bucket to check.
        sensor: Sensor name, e.g. 'ls'.

    Returns:
        The (id, year) of each task with a STAC item.
    """
    owners = {owner_for_region(task["region"]) for task in input_tasks}
    existing_keys: set[str] = set()
    for owner in owners:
        prefix = f"{build_prefix(bucket, owner, sensor, dataset_id, version)}/"
        logger.info(f"Finding STAC items under prefix: {prefix}")
        existing_keys |= _find_stac_items(bucket, prefix)
    logger.info(f"Found {len(existing_keys)} existing STAC items, which may include tasks not asked for.")

    _is_bucket_source_coop = is_bucket_source_coop(bucket)
    existing_tasks: set[tuple[str, int]] = set()
    for task in input_tasks:
        itempath = PrefixedS3ItemPath(
            key_prefix=source_coop_prefix(dataset_id) if _is_bucket_source_coop else None,
            prefix=owner_for_region(task["region"]),
            bucket=bucket,
            sensor=SENSOR,
            dataset_id=dataset_id,
            version=version,
            time=str(task["year"]),
            full_path_prefix=get_public_url_base(bucket),
        )
        if itempath.stac_path(parse_tile_id(task["id"]), absolute=False) in existing_keys:
            existing_tasks.add((task["id"], task["year"]))
    return existing_tasks


def make_tasks(
    years: list[int],
    bucket: str,
    region: Literal["all", "pacific", "non-pacific"],
    dataset: Literal["geomad", "lulc"],
    version: str,
    overwrite: bool,
    sensor: str,
) -> list[dict]:
    """The tile and year tasks for a region, without those whose STAC item already exists (unless overwrite).

    Args:
        years: Years to make tasks for.
        bucket: S3 bucket to check for existing outputs.
        region: The grid region, or 'all'.
        dataset: 'geomad' or 'lulc'.
        version: The dataset version.
        overwrite: Keep tasks whose outputs exist.
        sensor: Sensor name, e.g. 'ls'.

    Returns:
        Tasks as {'id': 'x_y', 'year': year, 'region': region} dicts.
    """
    logger.info(f"Generating tasks for years: {years} and region: {region}")
    tiles = get_grid_tiles(format="list", grids=region, overwrite=False)
    logger.info(f"Number of tasks: {len(years) * len(tiles)} (years: {len(years)}, tiles: {len(tiles)})")

    input_tasks = []
    for year in years:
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

    return input_tasks


def make_mosaic_tasks(
    years: list[int],
    countries: list[str],
    bucket: str,
    dataset: Literal["geomad", "lulc"],
    version: str,
    overwrite: bool,
    sensor: str,
) -> list[dict]:
    """The country and year mosaic tasks, without those whose STAC item already exists (unless overwrite).

    Args:
        years: Years to make tasks for.
        countries: ISO 3166-1 alpha-3 country codes, e.g. ['FJI', 'TON'].
        bucket: S3 bucket to check for existing outputs.
        dataset: 'geomad' or 'lulc'.
        version: The dataset version.
        overwrite: Keep tasks whose outputs exist.
        sensor: Sensor name, e.g. 'ls'.

    Returns:
        Tasks as {'year': year, 'country': code} dicts.
    """
    tasks = [{"year": str(year), "country": country} for year in years for country in countries]
    if overwrite:
        return tasks
    existing = _find_stac_items(bucket, collection_key(bucket, sensor, dataset, f"{version}/mosaic/"))
    remaining = [
        t
        for t in tasks
        if f"{mosaic_key_stem(t['country'], t['year'], dataset, version, bucket, sensor)}.stac-item.json"
        not in existing
    ]
    logger.info(f"Filtered: {len(tasks) - len(remaining)} already exist, {len(remaining)} remaining.")
    return remaining
