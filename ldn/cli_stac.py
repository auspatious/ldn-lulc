# Based on https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
import asyncio
import json
import logging
from typing import Annotated, Literal

import obstore
import typer
from dep_tools.aws import s3_store
from dep_tools.stac_geoparquet import PARQUET_MEDIA_TYPE, read_stac_items, write_stac_geoparquet
from pystac import (
    Link,
    MediaType,
)

from ldn.stac import build_collection, calc_stac_extent, model_item_id, visualisation_link
from ldn.utils import (
    BUCKET_REGION,
    GEOMAD_VERSION,
    LULC_VERSION,
    MODEL_VERSION,
    SENSOR,
    LdnError,
    build_prefix,
    dataset_prefix,
    get_pathstyle_url_base,
    get_public_url_base,
    get_stac_geoparquet_key,
    is_bucket_source_coop,
    load_stac_geoparquet_features,
    model_key,
    owner_for_region,
    product_url,
    source_coop_collection,
    source_coop_prefix,
    version_for_dataset,
)

stac_app = typer.Typer()
logger = logging.getLogger(__name__)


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
):
    """Create and write a STAC collection JSON for the specified dataset.

    It links to the STAC-Geoparquet index of the version it was made from, and for LULC to the model's STAC item in the
    same bucket.
    """

    if single_region and not product_owner:
        raise LdnError("product_owner must be provided when single_region is True.")

    version = version_for_dataset(dataset, geomad_version, lulc_version)

    public_url = product_url(bucket, dataset, url_root)
    _is_source_coop = is_bucket_source_coop(bucket)
    _dataset_prefix = dataset_prefix(product_owner, sensor, dataset)
    collection_url_root = f"{public_url}/collections/{_dataset_prefix}"

    parquet_key = get_stac_geoparquet_key(bucket, product_owner, sensor, dataset, version)

    item_collection = load_stac_geoparquet_features(bucket, parquet_key)
    extent = calc_stac_extent(item_collection)
    collection = build_collection(dataset, extent, single_region, _is_source_coop)

    key = f"{_dataset_prefix}/collection.json"
    if _is_source_coop:
        key = f"{source_coop_prefix(dataset)}/{key}"

    collection.remove_links("root")
    collection.remove_links("self")
    # Source.Coop's collection is the static file written here, which its items link to.
    collection.set_self_href(source_coop_collection(sensor, dataset)[1] if _is_source_coop else collection_url_root)
    collection.add_link(visualisation_link())
    collection.add_link(
        Link(
            rel="items",
            target=f"{get_public_url_base(bucket)}/{parquet_key}",
            media_type="application/vnd.apache.parquet",
            title=f"STAC-Geoparquet index ({version})",
        )
    )
    if dataset == "lulc":
        collection.add_link(
            Link(
                rel="derived_from",
                target=f"{get_public_url_base(bucket)}/"
                f"{model_key(bucket, model_version, f'{model_item_id(model_version)}.stac-item.json')}",
                media_type=MediaType.JSON,
                title=f"LULC classification model {model_version}",
            )
        )
    # DEP serves its collections from a STAC API. Source.Coop's is a static file.
    if not _is_source_coop:
        collection.add_link(Link(rel="root", target=public_url, media_type="application/json"))
        collection.add_link(Link(rel="items", target=f"{collection_url_root}/items", media_type="application/geo+json"))

    collection.validate()

    store = s3_store(bucket, BUCKET_REGION, default_content_type="application/json")
    obstore.put(store, key, json.dumps(collection.to_dict(), indent=2).encode())

    if not _is_source_coop:
        print(f"Wrote collection to {collection_url_root}")
        # Writes: https://dep-public-staging.s3.us-west-2.amazonaws.com/dep_ls_geomad/collection.json
        # TODO: update https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
    else:
        print(f"Wrote collection to {collection.get_self_href()}")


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
    """Build STAC-Geoparquet indexes from STAC items for given dataset and region(s).
    Find all STAC items across all targets and write a single combined Geoparquet.

    Reads from all prefixes, writes to a single region (e.g. dep_ls_geomad) or a generic prefix (e.g. ls_geomad)
     depending on the single_region flag.

    Args:
        dataset: Which dataset to index, e.g. 'geomad' or 'lulc'.
        region: Which region to index, e.g. 'pacific', 'non-pacific', or 'all'.
        geomad_version: Version string for GeoMAD dataset (used in S3 key paths).
        lulc_version: Version string for LULC dataset (used in S3 key paths).
        bucket: S3 bucket to read from and write to.
        product_owner: Optional override for the product owner prefix (derived from region if not set).
        single_region: Whether to use the single region prefix (e.g. 'dep_ls_geomad') or the generic many-region
          prefix (e.g. 'ls_geomad').
        sensor: Sensor name, e.g. 'ls' for Landsat.
        Returns:
            The URL to the generated STAC-Geoparquet file.
    """
    version = version_for_dataset(dataset, geomad_version, lulc_version)

    prefixes_to_index: list[str] = []
    parquet_key: str = ""
    if single_region:
        if not product_owner:
            raise LdnError("product_owner must be provided when single_region is True.")
        prefix = build_prefix(bucket, product_owner, sensor, dataset, version)
        prefixes_to_index.append(prefix)
        parquet_key = get_stac_geoparquet_key(bucket, product_owner, sensor, dataset, version)
    else:
        for r in ["pacific", "non-pacific"]:
            r_owner = owner_for_region(r)
            prefix = build_prefix(bucket, r_owner, sensor, dataset, version)
            prefixes_to_index.append(prefix)
        # product_owner?
        parquet_key = get_stac_geoparquet_key(bucket, product_owner, sensor, dataset, version)

    logging.info(f"{len(prefixes_to_index)} prefixes to index: {prefixes_to_index}")

    store = s3_store(bucket, BUCKET_REGION, default_content_type=PARQUET_MEDIA_TYPE)
    counts: dict[str, int] = {}

    async def batches():
        """Yield the STAC items under each prefix in batches, counting them."""
        for prefix in prefixes_to_index:
            counts[prefix] = 0
            # With a trailing slash, so e.g. version '0-2-1' doesn't also list '0-2-10'.
            async for batch in read_stac_items(store, f"{prefix}/"):
                counts[prefix] += len(batch)
                yield batch
            logger.info(f"Found {counts[prefix]} STAC items for prefix '{prefix}'.")
            if not counts[prefix]:
                logger.warning(f"No STAC items found for '{prefix}', skipping.")
        # Raising stops the write before it finishes, so no empty index is written.
        if not any(counts.values()):
            raise LdnError("No STAC items found under any prefix, cannot build index.")

    # Streamed: items are read concurrently and written as they arrive.
    url = f"{get_pathstyle_url_base(bucket)}/{parquet_key}"
    logger.info(f"Writing STAC-Geoparquet to {url}")
    count = asyncio.run(write_stac_geoparquet(batches(), parquet_key, store))
    logger.info(f"Done. Wrote {count} items to {url}. Is single region: {single_region}. Counts per prefix: {counts}")
