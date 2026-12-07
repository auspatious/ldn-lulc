# Based on https://github.com/digitalearthpacific/dep-stac/blob/main/dep_collections/dep_ls_geomad.py
import json
import logging
from typing import Annotated, Literal

import obstore
import typer
from dep_tools.aws import s3_store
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
    dataset_prefix,
    get_public_url_base,
    get_stac_geoparquet_key,
    is_bucket_source_coop,
    load_stac_geoparquet_features,
    model_key,
    source_coop_collection,
    source_coop_prefix,
    version_for_dataset,
)

collection_app = typer.Typer()
logger = logging.getLogger(__name__)


@collection_app.command()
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

    public_url = url_root or get_public_url_base(bucket)
    _is_source_coop = is_bucket_source_coop(bucket)
    if _is_source_coop:
        public_url = f"{public_url}/{source_coop_prefix(dataset)}"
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
