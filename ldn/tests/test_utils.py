import pytest

from ldn.utils import (
    LdnError,
    check_bucket_region,
    collection_key,
    collection_url,
    get_pathstyle_url_base,
    get_public_url_base,
    get_stac_geoparquet_key,
    parse_tile_id,
    parse_years,
    region_prefix,
    source_coop_prefix,
    version_for_dataset,
)

SOURCE_COOP = "us-west-2.opendata.source.coop"
DEP = "dep-public-staging"


def test_version_and_source_coop_prefix_for_dataset():
    """Each dataset gets its own version and Source.Coop prefix."""
    assert version_for_dataset("geomad", "1-0-0", "9-9-9") == "1-0-0"
    assert version_for_dataset("lulc", "9-9-9", "1-0-0") == "1-0-0"
    assert source_coop_prefix("geomad") == "auspatious/geomad-sids"
    assert source_coop_prefix("lulc") == "auspatious/lulc-sids"


@pytest.mark.parametrize(
    "bucket,region,dataset,expected",
    [
        (SOURCE_COOP, "pacific", "geomad", "auspatious/geomad-sids/dep_ls_geomad"),
        (SOURCE_COOP, "non-pacific", "lulc", "auspatious/lulc-sids/ci_ls_lulc"),
        (DEP, "pacific", "geomad", "dep_ls_geomad"),
    ],
)
def test_region_prefix(bucket, region, dataset, expected):
    """Each region has its own folder, so item IDs from the two grids can't collide. Source.Coop adds the product."""
    assert region_prefix(bucket, region, "ls", dataset) == expected


@pytest.mark.parametrize(
    "bucket,collection_folder,public_base",
    [
        (SOURCE_COOP, "auspatious/lulc-sids/ls_lulc", "https://data.source.coop"),
        (DEP, "dep_ls_lulc", f"https://s3.us-west-2.amazonaws.com/{DEP}"),
    ],
)
def test_bucket_keys_and_urls(bucket, collection_folder, public_base):
    """One collection folder per bucket holds its index, collection and models. Only Source.Coop has its own public
    URL, but the path-style S3 URL works for both."""
    collection_id = collection_folder.split("/")[-1]
    assert collection_key(bucket, "ls", "lulc", "models/m.joblib") == f"{collection_folder}/models/m.joblib"
    assert get_stac_geoparquet_key(bucket, "ls", "lulc", "0-0-1") == (
        f"{collection_folder}/0-0-1/{collection_id}.parquet"
    )
    assert get_public_url_base(bucket) == public_base
    assert get_pathstyle_url_base(bucket) == f"https://s3.us-west-2.amazonaws.com/{bucket}"
    assert collection_url(bucket, "ls", "lulc", None) == f"{public_base}/{collection_folder}/collection.json"
    assert collection_url(bucket, "ls", "lulc", "https://stac.example.com/collections") == (
        f"https://stac.example.com/collections/{collection_id}"
    )


def test_check_bucket_region():
    """Source.Coop holds both regions, DEP's buckets only the Pacific."""
    check_bucket_region(SOURCE_COOP, "non-pacific")
    check_bucket_region(DEP, "pacific")
    with pytest.raises(LdnError, match="only holds"):
        check_bucket_region(DEP, "non-pacific")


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
