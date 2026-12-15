"""Copy all LULC COGs and STAC items in the Source.Coop index from S3 to GCS, unchanged."""
# TODO: Should we use rclone for copying all data? Which is more performant?

from concurrent.futures import ThreadPoolExecutor

import obstore
import rustac
from obstore.store import GCSStore, S3Store

SRC_BUCKET = "us-west-2.opendata.source.coop"
SRC_PREFIX = "auspatious/lulc-sids"
DST_BUCKET = "ldn-lulc-public-dev"  # @Dimas change this to your GCS bucket name
VERSION = "0-3-0"
# One stac-geoparquet index of both regions.
INDEX = f"https://data.source.coop/{SRC_PREFIX}/ls_lulc/{VERSION}/ls_lulc.parquet"

src = S3Store(SRC_BUCKET, prefix=SRC_PREFIX, region="us-west-2", skip_signature=True)
dst = GCSStore(DST_BUCKET)


def copy_item(item: dict) -> None:
    """Copy one STAC item's JSON and asset files to GCS, at the same keys as under the Source.Coop prefix."""
    # @Dimas you can just copy the classification asset cloud optimised geotiff if you want.
    self_href = next(link["href"] for link in item["links"] if link["rel"] == "self")
    for href in [self_href, *(asset["href"] for asset in item["assets"].values())]:
        key = href.split(f"/{SRC_PREFIX}/", 1)[1]
        obstore.put(dst, key, obstore.get(src, key).bytes())
    print(f"Copied {item['id']}")


def main() -> None:
    """Copy every item in the index to GCS."""
    items = rustac.read_sync(INDEX)["features"]
    print(f"Copying {len(items)} items")
    # Copies are network bound, so threads run them in parallel.
    with ThreadPoolExecutor(32) as pool:
        list(pool.map(copy_item, items))


if __name__ == "__main__":
    main()
