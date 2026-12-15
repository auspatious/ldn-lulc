"""Register LULC COGs already copied to GCS (by copy_aws_to_gcp.py) as COG-backed GEE assets."""

import ee
import rustac
from copy_aws_to_gcp import DST_BUCKET, INDEX, SRC_PREFIX, VERSION

GEE_PROJECT = ""  # @Dimas fill in your GEE project ID here.


def register_item(item: dict) -> None:
    """Register one STAC item's COG assets in GCS as one multi-band COG-backed image in its region's collection."""
    # STAC hrefs point at Source.Coop. The COGs are at the same keys in GCS.
    tilesets = [
        {"id": name, "sources": [{"uris": [f"gs://{DST_BUCKET}/{asset['href'].split(f'/{SRC_PREFIX}/', 1)[1]}"]}]}
        for name, asset in item["assets"].items()
        if "geotiff" in asset["type"]  # Skip the thumbnail and source-items, which aren't images.
    ]
    region = item["id"].split("_", 1)[0]  # dep (Pacific) or ci (non-Pacific)
    manifest = {
        "name": f"projects/{GEE_PROJECT}/assets/{region}_ls_lulc_{VERSION}/{item['id']}",
        "tilesets": tilesets,
        "bands": [{"id": t["id"], "tileset_id": t["id"], "tileset_band_index": 0} for t in tilesets],
        "start_time": item["properties"]["datetime"],
        "properties": {
            "tile_id": item["properties"]["dep:tile_id"],
            "year": int(item["properties"]["datetime"][:4]),
            "version": VERSION,
            "stac_item": next(link["href"] for link in item["links"] if link["rel"] == "self"),
        },
    }
    ee.data.startExternalImageIngestion(manifest, True)
    print(f"Registered {manifest['name']}")


def main() -> None:
    """Register every item in the index into one GEE ImageCollection per region."""
    ee.Initialize(project=GEE_PROJECT)
    for region in ["dep", "ci"]:
        collection_id = f"projects/{GEE_PROJECT}/assets/{region}_ls_lulc_{VERSION}"
        try:
            ee.data.getAsset(collection_id)
        except ee.EEException:
            ee.data.createAsset({"type": "IMAGE_COLLECTION"}, collection_id)
    for item in rustac.read_sync(INDEX)["features"]:
        register_item(item)


if __name__ == "__main__":
    main()
