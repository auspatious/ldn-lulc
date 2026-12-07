"""The tile and year tasks the GeoMAD and LULC workflows run, without those already done."""

import logging
from typing import Literal

import obstore
from dep_tools.aws import s3_store

from ldn.grids import get_grid_tiles
from ldn.pipeline import PrefixedS3ItemPath
from ldn.utils import (
    BUCKET_REGION,
    SENSOR,
    dataset_prefix,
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


# _find_existing_tasks should be updated to use the same read logic for all buckets (with auth).
def _find_existing_tasks(
    input_tasks: list[dict],
    version: str,
    dataset_id: Literal["geomad", "lulc"],
    bucket: str,
    product_owner: str | None,
    sensor: str,
):
    """Check which tasks already have outputs using S3 listing.

    Lists all STAC items under each (bucket, owner) prefix and returns
    a set of (id, year) tuples for tasks whose output already exists.
    """
    region_owners: set[str] = set()
    if product_owner:
        logger.info(f"Using product owner override: {product_owner}")
        region_owners.add(product_owner)
    else:
        logger.info("No product owner override, deriving owner from input task region/s.")
        for task in input_tasks:
            r = task["region"]
            region_owners.add(owner_for_region(r, product_owner))

    _is_bucket_source_coop = is_bucket_source_coop(bucket)
    sc_prefix = source_coop_prefix(dataset_id) if _is_bucket_source_coop else None

    # List all STAC items under each region prefix
    existing_keys: dict[str, set[str]] = {}
    for region_owner in region_owners:
        # TODO: Use build_prefix() here.
        s3_prefix = f"{dataset_prefix(region_owner, sensor, dataset_id)}/{version}/"
        if _is_bucket_source_coop and sc_prefix:
            s3_prefix = f"{sc_prefix}/{s3_prefix}"
        logger.info(f"For region {region_owner}, finding STAC items under prefix: {s3_prefix}")
        existing_keys[f"{bucket}/{region_owner}"] = _find_stac_items(bucket, s3_prefix)

    total_existing = sum(len(v) for v in existing_keys.values())
    logger.info(
        f"Found {total_existing} existing STAC items in S3 (this value may be more than how many are going to be "
        f"processed because of input parameters to print-tasks)."
    )

    # Check each task against the set
    existing_tasks: set[tuple[str, str]] = set()
    for task in input_tasks:
        tile_id_tuple = parse_tile_id(task["id"])
        r = task["region"]
        owner = owner_for_region(r, product_owner)
        full_path_prefix = get_public_url_base(bucket)

        itempath = PrefixedS3ItemPath(
            key_prefix=sc_prefix if _is_bucket_source_coop else None,
            prefix=owner,
            bucket=bucket,
            sensor=SENSOR,
            dataset_id=dataset_id,
            version=version,
            time=str(task["year"]),
            full_path_prefix=full_path_prefix,
        )
        stac_key = itempath.stac_path(tile_id_tuple, absolute=False)

        lookup_key = f"{bucket}/{owner}"
        if stac_key in existing_keys.get(lookup_key, set()):
            existing_tasks.add((task["id"], task["year"]))

    return existing_tasks


def make_tasks(
    years: list[int],
    bucket: str,
    region: Literal["all", "pacific", "non-pacific"],
    dataset: Literal["geomad", "lulc"],
    version: str,
    product_owner: str | None,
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
        product_owner: Override the region-derived owner prefix.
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
            product_owner,
            sensor,
        )
        before_count = len(input_tasks)
        input_tasks = [t for t in input_tasks if (t["id"], t["year"]) not in existing]
        logger.info(f"Filtered: {before_count - len(input_tasks)} already exist, {len(input_tasks)} remaining.")
    else:
        logger.info("Overwrite enabled, skipping existence check.")

    return input_tasks
