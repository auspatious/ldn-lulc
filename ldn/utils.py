import logging
import re
from typing import Literal

from dep_tools.grids import COUNTRIES_AND_CODES as DEP_COUNTRIES_AND_CODES
from pystac import ItemCollection
from rustac import read_sync
from rustac import store as rustac_store

from ldn.aws import get_credential_provider

logger = logging.getLogger(__name__)


class LdnError(Exception):
    """Base exception for the ldn-lulc project."""


SIDS_COUNTRIES_AND_CODES = {
    # Caribbean
    "Anguilla": "AIA",
    "Antigua and Barbuda": "ATG",
    "Aruba": "ABW",
    "Bahamas": "BHS",
    "Barbados": "BRB",
    "Belize": "BLZ",
    "Bermuda": "BMU",
    "British Virgin Islands": "VGB",
    "Cayman Islands": "CYM",
    "Cuba": "CUB",
    "Curaçao": "CUW",
    "Dominica": "DMA",
    "Dominican Republic": "DOM",
    "Grenada": "GRD",
    "Guadeloupe": "GLP",
    "Guyana": "GUY",
    "Haiti": "HTI",
    "Jamaica": "JAM",
    "Martinique": "MTQ",
    "Montserrat": "MSR",
    "Puerto Rico": "PRI",
    "Saint Kitts and Nevis": "KNA",
    "Saint Lucia": "LCA",
    "Saint Vincent and the Grenadines": "VCT",
    "Sint Maarten": "SXM",
    "Suriname": "SUR",
    "Trinidad and Tobago": "TTO",
    "Turks and Caicos Islands": "TCA",
    "Virgin Islands, U.S.": "VIR",
    # Pacific
    "American Samoa": "ASM",
    "Cook Islands": "COK",
    "Fiji": "FJI",
    "French Polynesia": "PYF",
    "Guam": "GUM",
    "Kiribati": "KIR",
    "Marshall Islands": "MHL",
    "Micronesia": "FSM",
    "Nauru": "NRU",
    "New Caledonia": "NCL",
    "Niue": "NIU",
    "Northern Mariana Islands": "MNP",
    "Palau": "PLW",
    "Papua New Guinea": "PNG",
    "Samoa": "WSM",
    "Solomon Islands": "SLB",
    "Timor-Leste": "TLS",
    "Tonga": "TON",
    "Tuvalu": "TUV",
    "Vanuatu": "VUT",
    # Africa, Indian Ocean and Singapore
    "Cabo Verde": "CPV",
    "Comoros": "COM",
    "Guinea-Bissau": "GNB",
    "Maldives": "MDV",
    "Mauritius": "MUS",
    "São Tomé and Príncipe": "STP",
    "Seychelles": "SYC",
    "Singapore": "SGP",
}

ALL_COUNTRIES = {**SIDS_COUNTRIES_AND_CODES, **DEP_COUNTRIES_AND_CODES}
NON_DEP_COUNTRIES = {k: v for k, v in SIDS_COUNTRIES_AND_CODES.items() if k not in DEP_COUNTRIES_AND_CODES}

# TODO: Is GEOMAD_VERSION 0-3-0 very different to 0-2-1? We have either of those in the different environments.
GEOMAD_VERSION = "0-3-0"
# Keep TRAINING_DATA, LULC, & MODEL versions aligned
LULC_VERSION = "0-2-2"
MODEL_VERSION = "0-2-2"
TRAINING_DATA_VERSION = "0-2-2"
TEST_DATA_VERSION = "0-0-4"

REGION_PREFIXES = {"pacific": "dep", "non-pacific": "ci"}
REGION_CRS = {"pacific": "EPSG:3832", "non-pacific": "EPSG:6933"}

SENSOR = "ls"
GEOMAD_DATASET_ID = "geomad"
LULC_DATASET_ID = "lulc"

LS7_YEAR_THRESHOLD = 2012
TRAINING_DATA_YEARS = ["2020", "2021"]  # 2017-2021 have at least 2 LULC products to agree (2020 has 3)
CLASS_ATTR = "lulc"
LULC_NODATA = 255  # Same as no_data in typology_mapping.yaml
WGS84 = "EPSG:4326"


##### 3 kinds of buckets:

# 1. Plain (e.g. 'dep-public-staging').
# 2. Custom-domain bucket (dotted name) (e.g. 'data.ldn.auspatious.com').
# 3. Source.Coop buckets (e.g. 'us-west-2.opendata.source.coop') has public URL and extra prefix.

## What is needed for each:
# 1. Read and write direct S3: https://dep-public-staging.s3.us-west-2.amazonaws.com/{key}

# 2. Read: https://data.ldn.auspatious.com/{key}
# 2. Read and write direct S3: https://s3.us-west-2.amazonaws.com/data.ldn.auspatious.com/{key}
# 2. Virtual hosted style breaks (for write?). Need to use path style.

# 3. Read: https://data.source.coop/auspatious/geomad-sids/{key}
# 3. Read and write direct S3: https://s3.us-west-2.amazonaws.com/us-west-2.opendata.source.coop/auspatious/geomad-sids/{key}

# path style: https://s3.us-west-2.amazonaws.com/dep-public-staging/key
# virtual hosted style: https://dep-public-staging.s3.us-west-2.amazonaws.com/key


# All the buckets are in us-west-2. URLs use it, not the runner's AWS region.
BUCKET_REGION = "us-west-2"

# Default bucket for every command. Make targets and Argo workflows pass DEP buckets explicitly.
SOURCE_COOP_BUCKET = "us-west-2.opendata.source.coop"
SOURCE_COOP_URL = "https://data.source.coop"  # Public URL. Just used for STAC metadata so users can read it easily.
SOURCE_COOP_PREFIX_GEOMAD = "auspatious/geomad-sids"
SOURCE_COOP_PREFIX_LULC = "auspatious/lulc-sids"


def is_bucket_source_coop(bucket: str) -> bool:
    return bucket.endswith("source.coop")


def dataset_prefix(region: Literal["pacific", "non-pacific"], sensor: str, dataset_id: str) -> str:
    """Build a region's dataset prefix, e.g. 'dep_ls_geomad' (Pacific) or 'ci_ls_lulc' (non-Pacific)."""
    return f"{REGION_PREFIXES[region]}_{sensor}_{dataset_id}"


def source_coop_prefix(dataset_id: Literal["geomad", "lulc"]) -> str:
    """Return a dataset's product prefix on Source.Coop, e.g. 'auspatious/geomad-sids'."""
    if dataset_id == GEOMAD_DATASET_ID:
        return SOURCE_COOP_PREFIX_GEOMAD
    else:
        return SOURCE_COOP_PREFIX_LULC


def product_key(bucket: str, dataset: Literal["geomad", "lulc"], path: str) -> str:
    """S3 key of a path in a dataset's product: under the product's prefix on Source.Coop, otherwise unchanged.

    e.g. auspatious/geomad-sids/dep_ls_geomad   (Source.Coop)
         dep_ls_geomad                          (other buckets)
    """
    return f"{source_coop_prefix(dataset)}/{path}" if is_bucket_source_coop(bucket) else path


def region_prefix(
    bucket: str, region: Literal["pacific", "non-pacific"], sensor: str, dataset: Literal["geomad", "lulc"]
) -> str:
    """S3 key prefix of a region's folder in a dataset's product (no bucket, version or filename).

    e.g. dep_ls_geomad
         auspatious/geomad-sids/dep_ls_geomad   (Source.Coop)
    """
    return product_key(bucket, dataset, dataset_prefix(region, sensor, dataset))


def bucket_regions(bucket: str) -> list[Literal["pacific", "non-pacific"]]:
    """The regions a bucket holds: both on Source.Coop, only the Pacific in DEP's buckets."""
    return ["pacific", "non-pacific"] if is_bucket_source_coop(bucket) else ["pacific"]


def check_bucket_region(bucket: str, region: Literal["pacific", "non-pacific"]) -> None:
    """Raise LdnError if the bucket doesn't hold the region, e.g. non-Pacific outputs in DEP's buckets."""
    if region not in bucket_regions(bucket):
        raise LdnError(f"{bucket} only holds {bucket_regions(bucket)}, not {region}. Write {region} to Source.Coop.")


def collection_id(bucket: str, sensor: str, dataset: Literal["geomad", "lulc"]) -> str:
    """ID of a bucket's collection for a dataset, which also names its STAC-Geoparquet index.

    'ls_geomad' on Source.Coop, for both regions. 'dep_ls_geomad' in DEP's buckets, for the Pacific.
    """
    return f"{sensor}_{dataset}" if is_bucket_source_coop(bucket) else dataset_prefix("pacific", sensor, dataset)


def collection_key(bucket: str, sensor: str, dataset: Literal["geomad", "lulc"], path: str) -> str:
    """S3 key of a path in the bucket's collection folder, for files of all the regions in the bucket.

    The STAC-Geoparquet indexes, the collection, and for LULC the model, training and test data are here.

    e.g. dep_ls_lulc/models/0-2-2/lulc_random_forest_model.joblib
         auspatious/lulc-sids/ls_lulc/models/0-2-2/lulc_random_forest_model.joblib   (Source.Coop, both regions)
    """
    return product_key(bucket, dataset, f"{collection_id(bucket, sensor, dataset)}/{path}")


def collection_url(
    bucket: str, sensor: str, dataset: Literal["geomad", "lulc"], collection_url_root: str | None
) -> str:
    """URL of the bucket's collection for a dataset.

    In a STAC API when collection_url_root is set (e.g. DEP's, which dep-stac manages), otherwise the static
    collection.json in the collection folder (e.g. on Source.Coop).
    """
    if collection_url_root:
        return f"{collection_url_root}/{collection_id(bucket, sensor, dataset)}"
    return f"{get_public_url_base(bucket)}/{collection_key(bucket, sensor, dataset, 'collection.json')}"


def get_stac_geoparquet_key(bucket: str, sensor: str, dataset: Literal["geomad", "lulc"], version: str) -> str:
    """Return the S3 key of a bucket's STAC-Geoparquet index for a dataset version (no bucket).

    e.g. dep_ls_geomad/0-3-0/dep_ls_geomad.parquet
         auspatious/geomad-sids/ls_geomad/0-3-0/ls_geomad.parquet   (Source.Coop, both regions)
    """
    return collection_key(bucket, sensor, dataset, f"{version}/{collection_id(bucket, sensor, dataset)}.parquet")


def get_stac_geoparquet_url(bucket: str, key: str) -> str:
    """Return the URL to the GeoMAD STAC-Geoparquet file for use with rustac/DuckDB.

    Args:
        bucket: The S3 bucket name or custom domain.
        key: The S3 key for the STAC-Geoparquet file.

    Returns:
        Path style URL to the STAC-Geoparquet file. e.g. https://s3.us-west-2.amazonaws.com/us-west-2.opendata.source.coop/auspatious/geomad-sids/dep_ls_geomad/0-3-0/dep_ls_geomad.parquet
    """
    return f"{get_pathstyle_url_base(bucket)}/{key}"


def parse_years(years: str) -> list[int]:
    """Parse a years string into a list of integers.

    Accepts a comma-separated list (e.g. '2020,2021') or a range (e.g. '2010-2023').
    Ranges must be ascending (e.g. '2020-2023').
    """
    if "," in years:
        return [int(y.strip()) for y in years.split(",")]
    elif "-" in years:
        start_year, end_year = map(int, years.split("-"))
        if start_year > end_year:
            raise ValueError(f"Invalid year range: '{years}'. Start year must be <= end year.")
        return list(range(start_year, end_year + 1))
    else:
        return [int(years)]


def version_for_dataset(
    dataset: Literal["geomad", "lulc"],
    geomad_version: str,
    lulc_version: str,
) -> str:
    """Return the version string for the given dataset name."""
    return geomad_version if dataset == GEOMAD_DATASET_ID else lulc_version


def parse_tile_id(tile_id: str) -> tuple[int, int]:
    """Parse a tile ID like '028_030', '28,30' or '28-30' into (x, y). Raises LdnError if it isn't two integers."""
    parts = [int(i) for i in re.split(r"[,\-_]", tile_id)]
    if len(parts) != 2:
        raise LdnError(f"Tile ID must split into 2 integers, got {parts} from '{tile_id}'")
    return parts[0], parts[1]


def get_pathstyle_url_base(bucket: str) -> str:
    """Path HTTPS base for STAC item links and user-facing URLs.

    e.g. https://s3.us-west-2.amazonaws.com/dep-public-staging               (path-style, dotted name)
         https://s3.us-west-2.amazonaws.com/data.ldn.auspatious.com          (path-style, dotted name)
         https://s3.us-west-2.amazonaws.com/us-west-2.opendata.source.coop   (Source.Coop)
    """
    return f"https://s3.{BUCKET_REGION}.amazonaws.com/{bucket}"


def get_public_url_base(bucket: str) -> str:
    """Public HTTPS base for STAC item links and user-facing URLs.

    e.g. https://s3.us-west-2.amazonaws.com/dep-public-staging      (path-style, dotted name)
         https://s3.us-west-2.amazonaws.com/data.ldn.auspatious.com  (path-style, dotted name)
         https://data.source.coop                                     (Source.Coop)
    """
    if is_bucket_source_coop(bucket):
        return SOURCE_COOP_URL
    return get_pathstyle_url_base(bucket)


def load_stac_geoparquet_features(bucket: str, prefix: str) -> ItemCollection:
    """Load all STAC items from a STAC-geoparquet file.

    Args:
        bucket: The S3 bucket name or custom domain.
        prefix: The prefix to the STAC-Geoparquet file e.g. 'dep_ls_geomad/0-3-0/dep_ls_geomad.parquet'
        or 'auspatious/geomad-sids/dep_ls_geomad/0-3-0/dep_ls_geomad.parquet'.

    Returns:
        ItemCollection of STAC items.
    """
    store = rustac_store.S3Store(bucket, credential_provider=get_credential_provider())

    feature_collection = read_sync(prefix, store=store)
    features = feature_collection.get("features", [])
    if not features:
        raise LdnError("No items found.")
    logger.info(f"Loaded {len(features)} features from {prefix}")
    return ItemCollection(features)
