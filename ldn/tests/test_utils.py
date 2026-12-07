import pytest

from ldn.utils import (
    NON_PACIFIC_OWNER,
    PACIFIC_OWNER,
    LdnError,
    collection_key,
    dataset_prefix,
    get_pathstyle_url_base,
    get_public_url_base,
    get_stac_geoparquet_key,
    index_key,
    lulc_key,
    model_key,
    owner_for_region,
    parse_tile_id,
    parse_years,
    product_url,
    source_coop_prefix,
    version_for_dataset,
)


@pytest.mark.parametrize(
    "region,product_owner,expected",
    [
        ("pacific", None, PACIFIC_OWNER),
        ("non-pacific", None, NON_PACIFIC_OWNER),
        ("pacific", "custom", "custom"),
        ("non-pacific", "custom", "custom"),
    ],
)
def test_owner_for_region(region, product_owner, expected):
    """The region's owner, unless overridden."""
    assert owner_for_region(region, product_owner) == expected


@pytest.mark.parametrize(
    "owner,dataset,expected",
    [("dep", "geomad", "dep_ls_geomad"), ("ci", "lulc", "ci_ls_lulc"), (None, "geomad", "ls_geomad")],
)
def test_dataset_prefix(owner, dataset, expected):
    """owner_sensor_dataset, or sensor_dataset without an owner (many-region products)."""
    assert dataset_prefix(owner, "ls", dataset) == expected


def test_version_and_source_coop_prefix_for_dataset():
    """Each dataset gets its own version and Source.Coop prefix."""
    assert version_for_dataset("geomad", "1-0-0", "9-9-9") == "1-0-0"
    assert version_for_dataset("lulc", "9-9-9", "1-0-0") == "1-0-0"
    assert source_coop_prefix("geomad") == "auspatious/geomad-sids"
    assert source_coop_prefix("lulc") == "auspatious/lulc-sids"


@pytest.mark.parametrize(
    "bucket,product_owner,dataset,key,public_base",
    [
        (
            "us-west-2.opendata.source.coop",
            None,
            "geomad",
            "auspatious/geomad-sids/ls_geomad/0-0-1/ls_geomad.parquet",
            "https://data.source.coop",
        ),
        (
            "dep-public-staging",
            "dep",
            "geomad",
            "dep_ls_geomad/0-0-1/dep_ls_geomad.parquet",
            None,
        ),
    ],
)
def test_bucket_keys_and_urls(bucket, product_owner, dataset, key, public_base):
    """Only Source.Coop has a key prefix and its own public URL."""
    # Path-style URLs are always us-west-2. Buckets without their own public URL (None) use them.
    pathstyle = f"https://s3.us-west-2.amazonaws.com/{bucket}"
    assert get_stac_geoparquet_key(bucket, product_owner, "ls", dataset, "0-0-1") == key
    assert get_pathstyle_url_base(bucket) == pathstyle
    assert get_public_url_base(bucket) == (public_base or pathstyle)


@pytest.mark.parametrize(
    "tile_id,expected",
    [("028_030", (28, 30)), ("28,30", (28, 30)), ("28-30", (28, 30)), ("0_0", (0, 0))],
)
def test_parse_tile_id_valid(tile_id, expected):
    """Zero padded or not, with any of the separators."""
    assert parse_tile_id(tile_id) == expected


@pytest.mark.parametrize(
    "tile_id,error",
    [("28", LdnError), ("28_30_40", LdnError), ("", ValueError), ("abc_def", ValueError)],
)
def test_parse_tile_id_invalid(tile_id, error):
    """Anything but two integers raises."""
    with pytest.raises(error):
        parse_tile_id(tile_id)


@pytest.mark.parametrize(
    "years,expected",
    [
        ("2020", [2020]),
        ("2020,2021,2022", [2020, 2021, 2022]),
        ("2020, 2021", [2020, 2021]),
        ("2010-2023", list(range(2010, 2024))),
        ("2020-2020", [2020]),
    ],
)
def test_parse_years_valid(years, expected):
    """A year, a comma-separated list, or an inclusive range."""
    assert parse_years(years) == expected


@pytest.mark.parametrize(
    "years,match",
    [("abc", "invalid literal"), ("2020,abc", "invalid literal"), ("", "invalid literal"), ("2023-2020", "Start year")],
)
def test_parse_years_invalid(years, match):
    """Non-integers and reversed ranges raise."""
    with pytest.raises(ValueError, match=match):
        parse_years(years)


@pytest.mark.parametrize(
    "bucket,key",
    [
        ("dep-public-staging", "dep_ls_lulc/models/0-2-2/m.joblib"),
        ("us-west-2.opendata.source.coop", "auspatious/lulc-sids/ls_lulc/models/0-2-2/m.joblib"),
    ],
)
def test_model_key(bucket, key):
    """Models are in the bucket's LULC collection folder."""
    assert model_key(bucket, "0-2-2", "m.joblib") == key


@pytest.mark.parametrize(
    "bucket,url_root,expected",
    [
        ("dep-public-staging", None, "https://s3.us-west-2.amazonaws.com/dep-public-staging"),
        ("dep-public-staging", "https://stac.example.com", "https://stac.example.com"),
        ("us-west-2.opendata.source.coop", None, "https://data.source.coop/auspatious/lulc-sids"),
    ],
)
def test_product_url(bucket, url_root, expected):
    """The bucket's (or url_root's) URL, under the product's prefix on Source.Coop."""
    assert product_url(bucket, "lulc", url_root) == expected


@pytest.mark.parametrize(
    "bucket,region,key",
    [
        ("dep-public-staging", "pacific", "dep_ls_lulc/training_data/0-0-1/pacific/066/021/2020/samples.csv"),
        (
            "us-west-2.opendata.source.coop",
            "non-pacific",
            "auspatious/lulc-sids/ci_ls_lulc/training_data/0-0-1/non-pacific/066/021/2020/samples.csv",
        ),
    ],
)
def test_lulc_key(bucket, region, key):
    """Training and test data are in the region's LULC folder, like its LULC items."""
    assert lulc_key(bucket, region, f"training_data/0-0-1/{region}/066/021/2020/samples.csv") == key


@pytest.mark.parametrize(
    "bucket,folder",
    [("dep-public-staging", "dep_ls_lulc"), ("us-west-2.opendata.source.coop", "auspatious/lulc-sids/ls_lulc")],
)
def test_collection_folder_keys(bucket, folder):
    """The bucket's collection, index and models are in its one collection folder."""
    assert collection_key(bucket, "ls", "lulc", "collection.json") == f"{folder}/collection.json"
    assert index_key(bucket, "ls", "lulc", "0-0-1") == f"{folder}/0-0-1/{folder.split('/')[-1]}.parquet"
