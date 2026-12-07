import logging
import re
from typing import Literal

from dep_tools.aws import s3_store
from dep_tools.grids import COUNTRIES_AND_CODES as DEP_COUNTRIES_AND_CODES
from numpy import nan
from pystac import ItemCollection
from rustac import read_sync
from xarray import full_like

logger = logging.getLogger(__name__)


# Our custom exception class for the project. Good for filtering errors in processing.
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

# Merge dicts, DEP override SIDS if duplicate name
ALL_COUNTRIES = {**SIDS_COUNTRIES_AND_CODES, **DEP_COUNTRIES_AND_CODES}

# Get SIDS countries that are not in DEP for CI Grid use.
NON_DEP_COUNTRIES = {k: v for k, v in SIDS_COUNTRIES_AND_CODES.items() if k not in DEP_COUNTRIES_AND_CODES}


# TODO: Is GEOMAD_VERSION 0-3-0 very different to 0-2-1? We have either of those in the different environments.
GEOMAD_VERSION = "0-3-0"
# Keep LULC and MODEL versions aligned. TRAINING_DATA can be older when a model only removes features: model 0-2-2
# reuses training data 0-2-1, which has the features it removed, and the training notebook drops them.
LULC_VERSION = "0-2-2"
MODEL_VERSION = "0-2-2"
TRAINING_DATA_VERSION = "0-2-1"
# TEST_DATA_VERSION is independent of the other versions and changes should be minimised. Like the training data, it
# can have more features than the model uses (since issue #164).
TEST_DATA_VERSION = "0-0-3"

PACIFIC_OWNER = "dep"
NON_PACIFIC_OWNER = "ci"

SENSOR = "ls"
GEOMAD_DATASET_ID = "geomad"
LULC_DATASET_ID = "lulc"

LS7_YEAR_THRESHOLD = 2012
# Years with training data. Each year from 2017 to 2021 has at least 2 LULC products to agree (2020 has 3), see
# plan-label-propagation2.md.
# The years the products cover.
FIRST_YEAR = 2000
LAST_YEAR = 2025
TRAINING_DATA_YEARS = ["2020", "2021"]
CLASS_ATTR = "lulc"
# Nodata for LULC classes, in the reference products and our outputs (no_data in typology_mapping.yaml).
LULC_NODATA = 255
WGS84 = "EPSG:4326"

# Landsat surface reflectance bands, and the GeoMAD median absolute deviation bands.
REFLECTANCE_BANDS = ["red", "green", "blue", "nir08", "swir16", "swir22"]
MAD_BANDS = ["emad", "smad", "bcmad"]
# GeoMAD output bands that the LULC classification pipeline needs (excludes "count").
GEOMAD_BANDS = REFLECTANCE_BANDS + MAD_BANDS
# Landsat Collection 2 scaling constants (USGS)
LANDSAT_SCALE = 0.0000275
LANDSAT_OFFSET = -0.2


# 2 kinds of buckets:
# 1. DEP (e.g. 'dep-public-staging'): keys and public URLs are the S3 ones.
# 2. Source.Coop ('us-west-2.opendata.source.coop'): keys are under 'auspatious/<product>/', and public URLs are on
#    https://data.source.coop.
# S3 URLs are path style (https://s3.us-west-2.amazonaws.com/<bucket>/<key>), because virtual hosted style
# (https://<bucket>.s3.us-west-2.amazonaws.com/<key>) breaks for dotted bucket names like Source.Coop's.

# All the buckets are in us-west-2. URLs use it, not the runner's AWS region.
BUCKET_REGION = "us-west-2"

# Source.Coop's AWS bucket, with both regions.
SOURCE_COOP_BUCKET = "us-west-2.opendata.source.coop"
SOURCE_COOP_URL = "https://data.source.coop"  # Public URL. Just used for STAC metadata so users can read it easily.
SOURCE_COOP_PREFIX_GEOMAD = "auspatious/geomad-sids"
SOURCE_COOP_PREFIX_LULC = "auspatious/lulc-sids"


def is_bucket_source_coop(bucket: str) -> bool:
    """Determine if a bucket is a Source.Coop bucket based on its name."""
    return bucket.endswith("source.coop")


def owner_for_region(
    region: Literal["pacific", "non-pacific"],
    product_owner: str | None = None,
) -> str:
    """Return the short owner prefix for a given region (e.g. 'dep' or 'ci').

    If product_owner is set, it overrides the region-based lookup.
    """
    if product_owner is not None:
        return product_owner
    return PACIFIC_OWNER if region == "pacific" else NON_PACIFIC_OWNER


def dataset_prefix(owner: str | None, sensor: str, dataset_id: str) -> str:
    """Build the full dataset prefix from owner, sensor, and dataset_id (owner optional).

    Args:
        owner: Short owner prefix (e.g. "dep" or "ci").
        sensor: Sensor identifier (e.g. "ls").
        dataset_id: Dataset identifier (e.g. "geomad" or "lulc").

    Returns:
        Full prefix like "dep_ls_geomad" or "ci_ls_lulc" or "ls_geomad" if owner is None.
    """
    if owner:
        return f"{owner}_{sensor}_{dataset_id}"
    else:
        return f"{sensor}_{dataset_id}"


def get_stac_geoparquet_key(
    bucket: str,
    product_owner: str | None,
    sensor: str,
    dataset: Literal["geomad", "lulc"],
    version: str,
) -> str:
    """Return the S3 key for the STAC-Geoparquet file (no bucket etc.).

    Args:
        bucket: The S3 bucket name.
        product_owner: The product owner prefix (e.g. 'dep' or 'ci').
        sensor: Sensor identifier (e.g. 'ls').
        dataset: The dataset type (e.g. 'geomad' or 'lulc').
        version: Version string.

    Returns:
        S3 key string e.g. 'auspatious/geomad-sids/ls_geomad/0-3-0/ls_geomad.parquet'
        or 'ls_geomad/0-3-0/ls_geomad.parquet' for a standard bucket.
    """
    filename = dataset_prefix(product_owner, sensor, dataset) + ".parquet"
    prefix_with_sc = build_prefix(bucket, product_owner, sensor, dataset, version)

    return f"{prefix_with_sc}/{filename}"


def get_analysis_epsg(
    region: Literal["pacific", "non-pacific"],
) -> Literal["EPSG:3832", "EPSG:6933"]:
    """Return the appropriate EPSG code for analysis based on the region."""
    if region == "pacific":
        return "EPSG:3832"
    return "EPSG:6933"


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


def source_coop_prefix(dataset_id: Literal["geomad", "lulc"]) -> str:
    """Return the source.coop path prefix for a dataset"""
    if dataset_id == GEOMAD_DATASET_ID:
        return SOURCE_COOP_PREFIX_GEOMAD
    else:
        return SOURCE_COOP_PREFIX_LULC


def source_coop_collection(sensor: str, dataset: Literal["geomad", "lulc"]) -> tuple[str, str]:
    """ID and URL of a dataset's Source.Coop collection, a static file for both regions.

    e.g. ('ls_lulc', 'https://data.source.coop/auspatious/lulc-sids/ls_lulc/collection.json')
    """
    collection_id = f"{sensor}_{dataset}"
    return collection_id, f"{SOURCE_COOP_URL}/{source_coop_prefix(dataset)}/{collection_id}/collection.json"


def version_for_dataset(
    dataset: Literal["geomad", "lulc"],
    geomad_version: str,
    lulc_version: str,
) -> str:
    """Return the version string for the given dataset name."""
    return geomad_version if dataset == GEOMAD_DATASET_ID else lulc_version


def parse_tile_id(tile_id: str) -> tuple[int, int]:
    """Parse a tile ID string into a tuple of two integers.

    Accepts any of '_', ',', or '-' as separators, e.g. '028_030',
    '28,30', or '28-30'.

    Args:
        tile_id: A string containing two integers separated by '_', ',', or '-'.

    Returns:
        A tuple of two integers (x, y). These are not padded with zeros because they are integers, not strings.

    Raises:
        LdnError: If the tile ID does not split into exactly two integers.
    """
    parts = [int(i) for i in re.split(r"[,\-_]", tile_id)]
    if len(parts) != 2:
        raise LdnError(f"Tile ID must split into 2 integers, got {parts} from '{tile_id}'")
    return parts[0], parts[1]


def get_pathstyle_url_base(bucket: str) -> str:
    """Path HTTPS base for STAC item links and user-facing URLs.

    e.g. https://s3.us-west-2.amazonaws.com/dep-public-staging               (DEP)
         https://s3.us-west-2.amazonaws.com/us-west-2.opendata.source.coop   (Source.Coop)
    """
    return f"https://s3.{BUCKET_REGION}.amazonaws.com/{bucket}"


def get_public_url_base(bucket: str) -> str:
    """Public HTTPS base for STAC item links and user-facing URLs.

    e.g. https://s3.us-west-2.amazonaws.com/dep-public-staging      (DEP)
         https://data.source.coop                                     (Source.Coop)
    """
    if is_bucket_source_coop(bucket):
        return SOURCE_COOP_URL
    return get_pathstyle_url_base(bucket)


def product_url(bucket: str, dataset: Literal["geomad", "lulc"], url_root: str | None = None) -> str:
    """Public URL of a dataset's product: url_root (default the bucket's public URL), under its prefix on Source.Coop.

    e.g. https://s3.us-west-2.amazonaws.com/dep-public-staging      (DEP)
         https://data.source.coop/auspatious/geomad-sids           (Source.Coop)
    """
    base = url_root or get_public_url_base(bucket)
    return f"{base}/{source_coop_prefix(dataset)}" if is_bucket_source_coop(bucket) else base


def load_stac_geoparquet_features(bucket: str, prefix: str) -> ItemCollection:
    """Load all STAC items from a STAC-geoparquet file.

    Args:
        bucket: The S3 bucket name or custom domain.
        prefix: The prefix to the STAC-Geoparquet file e.g. 'dep_ls_geomad/0-3-0/dep_ls_geomad.parquet'
        or 'auspatious/geomad-sids/ls_geomad/0-3-0/ls_geomad.parquet'.

    Returns:
        ItemCollection of STAC items.
    """
    feature_collection = read_sync(prefix, store=s3_store(bucket, BUCKET_REGION))
    features = feature_collection.get("features", [])
    if not features:
        raise LdnError("No items found.")
    logger.info(f"Loaded {len(features)} features from {prefix}")
    return ItemCollection(features)


def build_prefix(
    bucket: str, product_owner: str | None, sensor: str, dataset: Literal["geomad", "lulc"], version: str
) -> str:
    """S3 key prefix (no bucket, no filename).

    e.g. dep_ls_geomad/0-3-0
         auspatious/geomad-sids/ls_geomad/0-3-0   (Source.Coop)
    """
    prefix = f"{dataset_prefix(product_owner, sensor, dataset)}/{version}"
    if is_bucket_source_coop(bucket):
        prefix = f"{source_coop_prefix(dataset)}/{prefix}"
    return prefix


def lulc_key(bucket: str, region: Literal["pacific", "non-pacific"], path: str) -> str:
    """S3 key of a path in a region's LULC folder, which has its training and test data, like its LULC items.

    e.g. dep_ls_lulc/training_data/0-2-1/pacific/...                        (DEP)
         auspatious/lulc-sids/ci_ls_lulc/training_data/0-2-1/non-pacific/...   (Source.Coop)
    """
    return build_prefix(bucket, owner_for_region(region), SENSOR, LULC_DATASET_ID, path)


def collection_id(bucket: str, sensor: str, dataset: Literal["geomad", "lulc"]) -> str:
    """ID of a bucket's collection of a dataset, which also names its folder and STAC-Geoparquet index.

    'ls_geomad' on Source.Coop, for both regions. 'dep_ls_geomad' in DEP's buckets, which is also the Pacific items'
    folder.
    """
    return dataset_prefix(None if is_bucket_source_coop(bucket) else PACIFIC_OWNER, sensor, dataset)


def collection_key(bucket: str, sensor: str, dataset: Literal["geomad", "lulc"], path: str) -> str:
    """S3 key of a path in the bucket's collection folder.

    It has the collection, the STAC-Geoparquet index of every item in the bucket, and for LULC the models and the
    training and test data. Items are in their region's folder instead.

    e.g. dep_ls_lulc/models/0-2-2/lulc_random_forest_model.joblib
         auspatious/lulc-sids/ls_lulc/models/0-2-2/lulc_random_forest_model.joblib   (Source.Coop)
    """
    key = f"{collection_id(bucket, sensor, dataset)}/{path}"
    return f"{source_coop_prefix(dataset)}/{key}" if is_bucket_source_coop(bucket) else key


def index_key(bucket: str, sensor: str, dataset: Literal["geomad", "lulc"], version: str) -> str:
    """S3 key of a dataset version's STAC-Geoparquet index, of every item in the bucket.

    e.g. dep_ls_geomad/0-3-0/dep_ls_geomad.parquet
         auspatious/geomad-sids/ls_geomad/0-2-1/ls_geomad.parquet   (Source.Coop)
    """
    return collection_key(bucket, sensor, dataset, f"{version}/{collection_id(bucket, sensor, dataset)}.parquet")


def model_key(bucket: str, version: str, filename: str) -> str:
    """S3 key of a file of a model version, which covers both regions, in the bucket's LULC collection folder."""
    return collection_key(bucket, SENSOR, LULC_DATASET_ID, f"models/{version}/{filename}")


# project the current land cover classes to UNCCD, based on the given mapping directory
def standardise_class(DataArray, mapping):
    # Create a copy to preserve original metadata
    remapped = full_like(DataArray, fill_value=nan)

    for original, new in mapping.items():
        remapped = remapped.where(DataArray != original, new)

    return remapped
