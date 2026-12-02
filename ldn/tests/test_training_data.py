import geopandas as gpd
import numpy as np
import pytest
import xarray as xr
from odc.geo.xr import assign_crs
from shapely.geometry import Point

from ldn.random_sampling import random_sampling
from ldn.training_data import (
    TEST_TILES,
    TRAINING_TILES,
    _cci_quality_filter,
    _wc_quality_filter,
    extract_geomad_dem_indices_values,
    filter_outliers,
    find_agreement,
    generate_training_data,
    lulc_products_for_year,
    remove_nan_samples,
)
from ldn.utils import CLASS_ATTR, LULC_NODATA, LdnError, parse_tile_id


class TestWcQualityFilter:
    def _make_ds(self, q1_vals, q2_vals):
        """Helper to create a dataset with the Sentinel-1 and Sentinel-2 count bands."""
        return xr.Dataset(
            {
                "input_quality.1": xr.DataArray(q1_vals, dims="x"),
                "input_quality.2": xr.DataArray(q2_vals, dims="x"),
            }
        )

    def test_both_counts_positive_passes(self):
        """Pixel passes with Sentinel-1 and enough Sentinel-2 observations."""
        ds = self._make_ds([5, 60], [3, 20])
        assert _wc_quality_filter(ds).all()

    def test_zero_s1_fails(self):
        """Pixel fails with a known Sentinel-1 count of 0."""
        ds = self._make_ds([0], [3])
        assert not _wc_quality_filter(ds).item()

    def test_low_s2_fails(self):
        """Pixel fails with a known Sentinel-2 count of 0 or 1."""
        ds = self._make_ds([5, 5], [0, 1])
        assert not _wc_quality_filter(ds).any()

    def test_two_s2_passes(self):
        """Pixel passes with 2 Sentinel-2 observations."""
        ds = self._make_ds([5], [2])
        assert _wc_quality_filter(ds).item()

    def test_undocumented_minus_two_is_nodata(self):
        """Pixel passes when Sentinel-2 is -2, as in the northern Fiji WorldCover files."""
        ds = self._make_ds([60], [-2])
        assert _wc_quality_filter(ds).item()

    def test_all_nodata_passes(self):
        """Pixel passes when both bands are nodata (negative)."""
        ds = self._make_ds([-1], [-1])
        assert _wc_quality_filter(ds).item()


class TestCciQualityFilter:
    def _make_ds(self, processed, change_count, obs_count):
        """Helper to create a CCI quality dataset."""
        return xr.Dataset(
            {
                "processed_flag": xr.DataArray(processed, dims="x"),
                "change_count": xr.DataArray(change_count, dims="x"),
                "observation_count": xr.DataArray(obs_count, dims="x"),
            }
        )

    def test_strict_passes(self):
        """Pixel passes strict filter: processed, stable, obs>=3."""
        ds = self._make_ds([1], [0], [5])
        result = _cci_quality_filter(ds)
        assert result.item()

    def test_strict_fails_low_obs(self):
        """Pixel fails strict filter with obs<3 but passes relaxed."""
        ds = self._make_ds([1], [0], [1])
        result = _cci_quality_filter(ds)
        assert result.item()  # Falls back to relaxed

    def test_not_processed_fails(self):
        """Pixel fails when not processed."""
        ds = self._make_ds([0], [0], [5])
        result = _cci_quality_filter(ds)
        assert not result.item()

    def test_unstable_fails(self):
        """Pixel fails when change_count > 0."""
        ds = self._make_ds([1], [1], [5])
        result = _cci_quality_filter(ds)
        assert not result.item()


class TestFindAgreement:
    @staticmethod
    def _lulc(value: int) -> xr.DataArray:
        """5x5 single class LULC layer."""
        values = np.full((5, 5), value, dtype="uint8")
        return xr.DataArray(values, dims=("y", "x"), coords={"y": np.arange(5), "x": np.arange(5)})

    def test_all_agree(self):
        """All three products agree on class 1."""
        result = find_agreement([self._lulc(1), self._lulc(1), self._lulc(1)])
        # Centre pixels (not edges) should have agreement
        assert result.values[2, 2] == 1

    def test_no_agreement(self):
        """No two products agree, result should be nodata (255)."""
        result = find_agreement([self._lulc(1), self._lulc(2), self._lulc(3)])
        assert (result.values == LULC_NODATA).all()

    def test_two_of_three_agree(self):
        """Two products agree, one disagrees."""
        result = find_agreement([self._lulc(6), self._lulc(6), self._lulc(2)])
        assert result.values[2, 2] == 6

    def test_nodata_excluded(self):
        """Products with value 0 (nodata) don't count."""
        result = find_agreement([self._lulc(1), self._lulc(0), self._lulc(1)])
        # The first and third agree on class 1
        assert result.values[2, 2] == 1

    def test_anchor_vote(self):
        """The 2020 agreement keeps its class where one product confirms it, and loses where both products agree."""
        wc, io, anchor = self._lulc(4), self._lulc(1), find_agreement([self._lulc(4), self._lulc(4)])
        assert find_agreement([wc, io, anchor]).values[2, 2] == 4
        assert find_agreement([self._lulc(2), self._lulc(2), anchor]).values[2, 2] == 2

    def test_two_products_agree(self):
        """With 2 products (e.g. CCI and IO for 2017-2019), both must agree."""
        assert find_agreement([self._lulc(3), self._lulc(3)]).values[2, 2] == 3

    def test_two_products_disagree(self):
        assert (find_agreement([self._lulc(3), self._lulc(5)]).values == LULC_NODATA).all()

    def test_shared_nodata_is_not_agreement(self):
        """Products that are both nodata (255) don't agree, so pixels next to nodata fail the neighbourhood filter."""
        values = np.full((5, 5), 1, dtype="uint8")
        values[:, :2] = LULC_NODATA  # Nodata in the first 2 columns
        layer = xr.DataArray(values, dims=("y", "x"), coords={"y": np.arange(5), "x": np.arange(5)})
        result = find_agreement([layer, layer])
        assert result.values[2, 2] == LULC_NODATA  # Next to nodata
        assert result.values[2, 3] == 1


class TestLulcProductsForYear:
    @pytest.mark.parametrize(
        "year,expected",
        [
            ("2017", ["esa-cci-lc", "io-lulc-annual-v02"]),
            ("2020", ["esa-worldcover", "esa-cci-lc", "io-lulc-annual-v02"]),
            ("2021", ["esa-worldcover", "io-lulc-annual-v02"]),
        ],
    )
    def test_products_with_data(self, year, expected):
        assert [p["product"] for p in lulc_products_for_year(year)] == expected

    @pytest.mark.parametrize("year", ["2010", "2022"])
    def test_fewer_than_two_products_raises(self, year):
        with pytest.raises(LdnError, match="at least 2"):
            lulc_products_for_year(year)


class TestRemoveNanSamples:
    def test_removes_rows_with_nan(self):
        """Rows with NaN in feature columns are removed."""
        gdf = gpd.GeoDataFrame(
            {
                "lulc": [1, 2, 3],
                "red": [0.1, np.nan, 0.3],
                "green": [0.2, 0.2, 0.3],
                "geometry": [Point(0, 0), Point(1, 1), Point(2, 2)],
            }
        )
        result = remove_nan_samples(gdf)
        assert len(result) == 2
        assert 1 not in result.index  # row with NaN removed

    def test_no_nans_unchanged(self):
        """All rows kept when no NaN values."""
        gdf = gpd.GeoDataFrame(
            {
                "lulc": [1, 2],
                "red": [0.1, 0.2],
                "geometry": [Point(0, 0), Point(1, 1)],
            }
        )
        result = remove_nan_samples(gdf)
        assert len(result) == 2

    def test_drops_spatial_ref_and_time(self):
        """Columns spatial_ref and time are dropped if present."""
        gdf = gpd.GeoDataFrame(
            {
                "lulc": [1],
                "red": [0.1],
                "spatial_ref": [0],
                "time": ["2020"],
                "geometry": [Point(0, 0)],
            }
        )
        result = remove_nan_samples(gdf)
        assert "spatial_ref" not in result.columns
        assert "time" not in result.columns


class TestFilterOutliers:
    def test_removes_some_outliers(self):
        """Outliers are removed (up to 5% cap per class)."""
        np.random.seed(42)
        n = 100
        # Create cluster with one obvious outlier
        red = np.concatenate([np.random.normal(0.5, 0.01, n - 1), [10.0]])
        green = np.concatenate([np.random.normal(0.3, 0.01, n - 1), [10.0]])

        gdf = gpd.GeoDataFrame(
            {
                "lulc": [1] * n,
                "red": red,
                "green": green,
                "geometry": [Point(i, i) for i in range(n)],
            }
        )
        result = filter_outliers(gdf)
        assert len(result) < n

    def test_small_class_skipped(self):
        """Classes with fewer than 6 samples are not filtered."""
        gdf = gpd.GeoDataFrame(
            {
                "lulc": [1, 1, 1, 1, 1],
                "red": [0.1, 0.2, 0.3, 0.4, 100.0],
                "green": [0.1, 0.2, 0.3, 0.4, 100.0],
                "geometry": [Point(i, i) for i in range(5)],
            }
        )
        result = filter_outliers(gdf)
        assert len(result) == 5

    def test_cap_limits_removal(self):
        """At most 5% of samples per class are removed."""
        np.random.seed(42)
        n = 200
        gdf = gpd.GeoDataFrame(
            {
                "lulc": [1] * n,
                "red": np.random.normal(0.5, 0.1, n),
                "green": np.random.normal(0.3, 0.1, n),
                "geometry": [Point(i, i) for i in range(n)],
            }
        )
        result = filter_outliers(gdf)
        removed = n - len(result)
        assert removed <= int(np.floor(n * 0.05))


class TestExtractGeomadDemIndicesValues:
    def test_extracts_band_values(self):
        """Band values are correctly extracted at sample locations."""
        x = np.arange(0, 100, 10, dtype=float)
        y = np.arange(0, 50, 10, dtype=float)
        red = np.arange(50, dtype=float).reshape(5, 10)

        ds = xr.Dataset(
            {
                "red": xr.DataArray(red, dims=("y", "x"), coords={"y": y, "x": x}),
            }
        )
        ds = assign_crs(ds, "EPSG:3832")

        # Sample at pixel centres
        samples = gpd.GeoDataFrame(
            {
                "lulc": [1, 2],
                "geometry": [Point(0, 0), Point(50, 20)],
            },
            crs="EPSG:3832",
        )

        result = extract_geomad_dem_indices_values(samples, ds, "EPSG:3832")
        assert "red" in result.columns
        assert len(result) == 2
        # Point (0, 0) -> y_idx=0, x_idx=0 -> red[0,0] = 0
        assert result.iloc[0]["red"] == 0.0
        # Point (50, 20) -> y_idx=2, x_idx=5 -> red[2,5] = 25
        assert result.iloc[1]["red"] == 25.0


class TestTestTiles:
    def test_not_next_to_training_tiles(self):
        """Test tiles are at least 2 tiles from every training tile in the same region, so none are neighbours."""
        for test_id, test_region, _ in TEST_TILES:
            test_x, test_y = parse_tile_id(test_id)
            for train_id, train_region, _ in TRAINING_TILES:
                train_x, train_y = parse_tile_id(train_id)
                distance = max(abs(test_x - train_x), abs(test_y - train_y))
                assert test_region != train_region or distance >= 2, (test_id, train_id)

    def test_unique(self):
        """Each test tile appears once."""
        assert len(TEST_TILES) == len({t[0] for t in TEST_TILES})


class TestRandomSampling:
    def _da(self, values):
        """Classified array on a latitude/longitude grid in WGS84."""
        return assign_crs(
            xr.DataArray(
                values,
                coords={"latitude": np.arange(values.shape[0]), "longitude": np.arange(values.shape[1])},
                dims=("latitude", "longitude"),
            ),
            "EPSG:4326",
        )

    def test_no_crs_raises(self):
        """Points without a CRS can't be located, so sampling fails."""
        with pytest.raises(LdnError, match="no CRS"):
            random_sampling(xr.DataArray(np.ones((4, 4))), n=4, class_n_range={1: (1, 4)}, seed=0)

    def test_same_seed_same_points(self):
        """The same seed gives identical points."""
        da = self._da(np.tile([1, 2], (50, 25)))
        a = random_sampling(da, n=40, class_n_range={1: (10, 30), 2: (10, 30)}, seed=0)
        b = random_sampling(da, n=40, class_n_range={1: (10, 30), 2: (10, 30)}, seed=0)
        assert a.geometry.equals(b.geometry)

    def test_class_n_clipped_to_range_and_available(self):
        """Area share is clipped to each class's (min, max), and to the pixels it has."""
        # 100x100: class 1 has 9,000 pixels, class 3 has 990, class 7 has 10.
        values = np.ones((100, 100), dtype="uint8")
        values[90:, :99] = 3
        values[90:, 99] = 7
        ranges = {1: (300, 500), 3: (500, 1000), 7: (500, 1000)}
        counts = random_sampling(self._da(values), n=2100, class_n_range=ranges, seed=0)[CLASS_ATTR].value_counts()
        # Class 1 by area is 1,890, capped at 500. Class 3 by area is 208, raised to 500. Class 7 has only 10 pixels.
        assert counts.to_dict() == {1: 500, 3: 500, 7: 10}

    def test_nodata_not_sampled(self):
        """Nodata pixels are never sampled."""
        values = np.full((10, 10), LULC_NODATA, dtype="uint8")
        values[:5] = 2
        samples = random_sampling(self._da(values), n=100, class_n_range={2: (500, 1000)}, seed=0)
        assert set(samples[CLASS_ATTR]) == {2}
        assert len(samples) == 50


class TestTrainingDataKey:
    @pytest.mark.parametrize(
        "bucket,tile_id,region,key",
        [
            (
                "us-west-2.opendata.source.coop",
                "013_050",
                "pacific",
                "auspatious/lulc-sids/ls_lulc/training_data/0-0-1/pacific/013/050/2020/samples.csv",
            ),
            (
                "us-west-2.opendata.source.coop",
                "119_126",
                "non-pacific",
                "auspatious/lulc-sids/ls_lulc/training_data/0-0-1/non-pacific/119/126/2020/samples.csv",
            ),
            # DEP's buckets only hold the Pacific.
            (
                "dep-public-staging",
                "013_050",
                "pacific",
                "dep_ls_lulc/training_data/0-0-1/pacific/013/050/2020/samples.csv",
            ),
        ],
    )
    def test_written_to_the_lulc_collection_folder(self, monkeypatch, bucket, tile_id, region, key):
        """Training data is in the bucket's LULC collection folder, with the model, split by region."""
        monkeypatch.setattr("ldn.training_data.object_exists", lambda bucket, key: False)
        keys = []
        monkeypatch.setattr("ldn.training_data.make_training_data", lambda *args: keys.append(args[8]))

        generate_training_data(
            tile_id=tile_id,
            year="2020",
            region=region,
            training_data_version="0-0-1",
            geomad_version="0-2-1",
            geomad_bucket=bucket,
            output_bucket=bucket,
            country_name="Fiji",
            country_code="FJI",
            n=10,
            overwrite=False,
            sensor="ls",
            split="train",
        )

        assert keys == [key]

    def test_refuses_non_pacific_in_dep_buckets(self):
        """DEP's buckets only hold the Pacific."""
        with pytest.raises(LdnError, match="only holds"):
            generate_training_data(
                tile_id="119_126",
                year="2020",
                region="non-pacific",
                geomad_bucket="dep-public-staging",
                output_bucket="dep-public-staging",
                country_name="Belize",
                country_code="BLZ",
            )
