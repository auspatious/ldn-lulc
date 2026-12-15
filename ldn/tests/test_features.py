from collections.abc import Callable
from datetime import datetime
from unittest.mock import MagicMock, patch

import numpy as np
import pytest
import xarray as xr
from dep_tools.utils import bbox_across_180
from odc.geo.geobox import GeoBox
from odc.geo.xr import assign_crs, xr_zeros
from planetary_computer import sign_url
from pyproj import Geod, Transformer
from pystac import Item
from pystac.extensions.projection import ProjectionExtension
from scipy.ndimage import generic_filter

from ldn.features import (
    FOCAL_FEATURES,
    FOCAL_PAD,
    _calculate_indices,
    _calculate_terrain_features,
    _focal_features,
    _load_dem_terrain,
    _merge_geographic_halves,
    _safe_divide,
    _scale_offset_landsat,
    crop_to_geobox,
    load_across_antimeridian,
)
from ldn.utils import LdnError

# Test-data factories


def _band_dataset(**bands: np.ndarray) -> xr.Dataset:
    """Build a Dataset from keyword-name to 2-D uint16 array, with nodata 0 declared like the GeoMAD STAC items."""
    return xr.Dataset({name: (("y", "x"), arr.astype(np.uint16), {"nodata": 0}) for name, arr in bands.items()})


def _spectral_dataset(nir=0.8, red=0.2, green=0.4, blue=0.1, swir16=0.5, swir22=0.3) -> xr.Dataset:
    """1x1 float Dataset with all bands required by _calculate_indices."""
    return xr.Dataset(
        {
            "nir08": xr.DataArray([[nir]]),
            "red": xr.DataArray([[red]]),
            "green": xr.DataArray([[green]]),
            "blue": xr.DataArray([[blue]]),
            "swir16": xr.DataArray([[swir16]]),
            "swir22": xr.DataArray([[swir22]]),
        }
    )


# DEMs on a 1 arcsecond WGS84 grid, like Copernicus DEM GLO-30.
ARCSEC = 1 / 3600


def _pixel_m(lat: float, east: bool) -> float:
    """Ground distance in metres of one pixel east (or north) at a latitude, from pyproj's geodesic."""
    return Geod(ellps="WGS84").inv(170, lat, 170 + ARCSEC * east, lat + ARCSEC * (not east))[2]


def _geo_dem(values: np.ndarray, lat: float = 0.0) -> xr.DataArray:
    """North-up DEM centred on latitude lat, with x/y in degrees."""
    rows, cols = values.shape
    dem = xr.DataArray(
        values.astype(np.float32),
        dims=("y", "x"),
        coords={
            "x": 170.0 + np.arange(cols) * ARCSEC,
            "y": lat + (np.arange(rows)[::-1] - rows // 2) * ARCSEC,
        },
        name="elevation",
    )
    return assign_crs(dem, "EPSG:4326")


def _flat_dem(size: int, elevation: float) -> xr.DataArray:
    """Square DEM at a constant elevation."""
    return _geo_dem(np.full((size, size), elevation))


def _x_ramp_dem(lat: float = 0.0) -> xr.DataArray:
    """3x3 DEM rising by exactly 1 m per pixel eastward, flat north-south."""
    return _geo_dem(np.array([[100, 101, 102]] * 3), lat)


def _y_ramp_dem(lat: float = 0.0) -> xr.DataArray:
    """3x3 DEM rising by exactly 1 m per pixel northward, flat east-west."""
    return _geo_dem(np.array([[102] * 3, [101] * 3, [100] * 3]), lat)


# Landsat scaling

SCALE = 0.0000275
OFFSET = -0.2


class TestScaleOffsetLandsat:
    def test_scales_clips_and_masks_nodata(self):
        """Raw values become float32 reflectance by the USGS formula, clipped to 0-1, with declared nodata as NaN."""
        ds = _band_dataset(red=np.array([[0, 1, 10_000, 50_000]]), nir08=np.array([[20_000, 0, 0, 0]]))
        result = _scale_offset_landsat(ds)
        assert result["red"].dtype == np.float32
        np.testing.assert_allclose(result["red"].values, [[np.nan, 0.0, 10_000 * SCALE + OFFSET, 1.0]], rtol=1e-6)
        assert result["nir08"].values[0, 0] == pytest.approx(20_000 * SCALE + OFFSET)

    def test_missing_nodata_raises(self):
        ds = xr.Dataset({"red": (("y", "x"), np.array([[0]], dtype=np.uint16))})
        with pytest.raises(LdnError, match="no declared nodata"):
            _scale_offset_landsat(ds)

    @pytest.mark.parametrize("passthrough_band", ["count", "emad", "smad", "bcmad"])
    def test_non_spectral_bands_pass_through_unmodified(self, passthrough_band):
        ds = _band_dataset(red=np.array([[10_000]]), **{passthrough_band: np.array([[42]])})
        result = _scale_offset_landsat(ds)
        assert result[passthrough_band].item() == 42
        assert result[passthrough_band].dtype == np.uint16


# Spectral indices

# Named constants so the expected-value expressions match the docstring formulas
# and are self-documenting when a test fails.
_NIR, _RED, _GREEN, _BLUE, _SWIR1, _SWIR2 = 0.8, 0.2, 0.4, 0.1, 0.5, 0.3


@pytest.fixture()
def spectral_ds():
    return _spectral_dataset(
        nir=_NIR,
        red=_RED,
        green=_GREEN,
        blue=_BLUE,
        swir16=_SWIR1,
        swir22=_SWIR2,
    )


@pytest.mark.parametrize(
    "num, den, expected",
    [
        (1.0, 2.0, 0.5),
        (np.nan, 2.0, np.nan),
        (1.0, np.nan, np.nan),
        (np.nan, 0.0, np.nan),
        (0.0, 0.0, -1.0),
        (1.0, 0.0, -1.0),
    ],
    ids=["divides", "nan numerator", "nan denominator", "nan over zero", "zero over zero", "nonzero over zero"],
)
def test_safe_divide(num, den, expected):
    """NaN if either input is NaN, zero_value if the denominator is 0, otherwise the quotient."""
    result = _safe_divide(xr.DataArray(np.float32(num)), xr.DataArray(np.float32(den)), -1)
    np.testing.assert_equal(result.item(), expected)
    assert result.dtype == np.float32


class TestCalculateIndices:
    """Each index gets its own test so failures point to exactly one formula."""

    def test_ndvi(self, spectral_ds):
        expected = (_NIR - _RED) / (_NIR + _RED)
        assert _calculate_indices(spectral_ds)["ndvi"].item() == pytest.approx(expected)

    def test_ndwi(self, spectral_ds):
        expected = (_GREEN - _NIR) / (_GREEN + _NIR)
        assert _calculate_indices(spectral_ds)["ndwi"].item() == pytest.approx(expected)

    def test_mndwi(self, spectral_ds):
        expected = (_GREEN - _SWIR1) / (_GREEN + _SWIR1)
        assert _calculate_indices(spectral_ds)["mndwi"].item() == pytest.approx(expected)

    def test_mbi(self, spectral_ds):
        expected = (_SWIR1 - _SWIR2 - _NIR) / (_SWIR1 + _SWIR2 + _NIR) + 0.5
        assert _calculate_indices(spectral_ds)["mbi"].item() == pytest.approx(expected)

    def test_baei(self, spectral_ds):
        expected = (_RED + 0.3) / (_GREEN + _SWIR1)
        assert _calculate_indices(spectral_ds)["baei"].item() == pytest.approx(expected)

    def test_bui_is_ndbi_minus_ndvi(self, spectral_ds):
        ndbi = (_SWIR1 - _NIR) / (_SWIR1 + _NIR)
        ndvi = (_NIR - _RED) / (_NIR + _RED)
        assert _calculate_indices(spectral_ds)["bui"].item() == pytest.approx(ndbi - ndvi)

    def test_outputs_are_the_bands_and_indices(self, spectral_ds):
        """ndbi is only an intermediate for bui, so it isn't kept."""
        assert set(_calculate_indices(spectral_ds).data_vars) == {
            *["nir08", "red", "green", "blue", "swir16", "swir22"],
            *["ndvi", "ndwi", "mndwi", "mbi", "baei", "bui"],
        }

    @pytest.mark.parametrize(
        "index, expected",
        [("ndvi", -1), ("ndwi", 1), ("mndwi", 1), ("mbi", -0.5), ("baei", np.nan), ("bui", 0)],
    )
    def test_all_zero_inputs_yield_dark_water_values(self, index, expected):
        """A zero denominator gives the index's dark water value, not inf. baei has none, so it is NaN."""
        ds = _spectral_dataset(nir=0.0, red=0.0, green=0.0, blue=0.0, swir16=0.0, swir22=0.0)
        np.testing.assert_equal(_calculate_indices(ds)[index].item(), expected)


# Terrain derivation


class TestComputeTerrain:
    """
    _calculate_terrain_features differentiates a geographic DEM and converts to ground metres.
    We verify the analytic cases we can reason about exactly:
    flat (slope = 0, no facing), ramps (slope = arctan(rise / run), facing away from the rise), the cos(latitude)
    shrinking of east-west distances, plus invariants that hold for any DEM.
    """

    def test_flat_dem_keeps_elevation_with_zero_slope(self):
        result = _calculate_terrain_features(_flat_dem(size=7, elevation=500.0))
        assert set(result.data_vars) == {"elevation", "slope"}
        np.testing.assert_array_equal(result["elevation"].values, 500.0)
        # Floating point coordinate spacing leaves ~1e-15 rounding, not exactly 0.
        np.testing.assert_allclose(result["slope"].values, 0.0, atol=1e-9)

    def test_terrain_rising_east_faces_west(self):
        result = _calculate_terrain_features(_x_ramp_dem())
        slope = np.arctan(1 / _pixel_m(0.0, east=True))
        assert result["slope"].values[1, 1] == pytest.approx(np.degrees(slope), rel=1e-4)

    def test_east_west_distances_shrink_with_latitude(self):
        """At 60 degrees a degree of longitude is about half as long, so an east-west ramp is about twice as steep."""
        steep = np.arctan(1 / _pixel_m(60.0, east=True))
        assert steep == pytest.approx(np.arctan(2 / _pixel_m(0.0, east=True)), rel=0.01)
        assert _calculate_terrain_features(_x_ramp_dem(lat=60.0))["slope"].values[1, 1] == pytest.approx(
            np.degrees(steep), rel=1e-4
        )
        # North-south distances change only slightly with latitude (ellipsoid flattening).
        expected = np.degrees(np.arctan(1 / _pixel_m(60.0, east=False)))
        assert _calculate_terrain_features(_y_ramp_dem(lat=60.0))["slope"].values[1, 1] == pytest.approx(
            expected, rel=1e-4
        )

    def test_outputs_are_float32(self):
        """float32 like the other features, although the latitudes are float64."""
        result = _calculate_terrain_features(_x_ramp_dem(lat=-18.0))
        assert {name: str(result[name].dtype) for name in result.data_vars} == dict.fromkeys(
            result.data_vars, "float32"
        )

    def test_output_spatial_coordinates_match_input(self):
        dem = _x_ramp_dem()
        result = _calculate_terrain_features(dem)
        np.testing.assert_array_equal(result["slope"].x.values, dem.x.values)
        np.testing.assert_array_equal(result["slope"].y.values, dem.y.values)


# load_across_antimeridian


def _am_geobox() -> GeoBox:
    """A small EPSG:3832 geobox centred on the antimeridian at 18S.

    1.2 km wide: bbox_across_180 can't split the footprint of a geobox under ~1 km across the antimeridian.
    """
    x_am, y_am = Transformer.from_crs("EPSG:4326", "EPSG:3832", always_xy=True).transform(180.0, -18.0)
    return GeoBox.from_bbox((x_am - 600, y_am - 600, x_am + 600, y_am + 600), "EPSG:3832", resolution=30)


def _item(west: float, east: float, crs: str) -> Item:
    """STAC item with a polygon footprint spanning west to east longitude, in a native CRS."""
    ring = [(west, -19.0), (east, -19.0), (east, -17.0), (west, -17.0), (west, -19.0)]
    geometry = {"type": "Polygon", "coordinates": [ring]}
    item = Item(
        id=f"{west}_{east}",
        geometry=geometry,
        bbox=[west, -19.0, east, -17.0],
        datetime=datetime(2020, 1, 1),
        properties={},
    )
    ProjectionExtension.add_to(item)
    ProjectionExtension.ext(item).code = crs
    return item


def test_load_across_antimeridian_raises_without_items():
    with patch("ldn.features.stac_load") as mock_load, pytest.raises(LdnError, match="No items on either side"):
        load_across_antimeridian([], _am_geobox(), "bilinear")
    mock_load.assert_not_called()


def test_load_across_antimeridian_loads_projected_items_onto_the_geobox():
    """UTM footprints span -180 to 180 and UTM coordinates don't wrap, so they load directly without splitting."""
    items = [_item(-180.0, 180.0, "EPSG:32760"), _item(-180.0, 180.0, "EPSG:32701")]
    geobox = _am_geobox()
    with patch("ldn.features.stac_load") as mock_load:
        load_across_antimeridian(items, geobox, "nearest")
    # Every item, unsplit, straight onto the geobox and lazy.
    mock_load.assert_called_once_with(items, geobox=geobox, chunks={}, resampling="nearest", patch_url=sign_url)


_STEP = 1 / 3600
# Pixels each side of 180 and of 18S: 30 arcseconds is ~900 m, so the halves cover _am_geobox.
_HALF_WIDTH = 30
_LATITUDE = -18.0 + np.arange(-_HALF_WIDTH, _HALF_WIDTH + 1) * _STEP


def _seam_half(longitude: np.ndarray, empty_last_column: bool) -> xr.Dataset:
    """One side of the antimeridian at 1 arcsecond, all 100 m, optionally with an empty last column."""
    data = np.full((len(_LATITUDE), len(longitude)), 100.0, dtype=np.float32)
    if empty_last_column:
        data[:, -1] = np.nan
    half = xr.Dataset(
        {"data": (("latitude", "longitude"), data)}, coords={"latitude": _LATITUDE, "longitude": longitude}
    )
    return assign_crs(half, "EPSG:4326")


# east ends with an empty column at 180. west starts at -180 with the float error odc gives (-179.99999999999997).
_EAST = _seam_half(180.0 - np.arange(_HALF_WIDTH, -1, -1) * _STEP, empty_last_column=True)
_WEST = _seam_half(np.nextafter(-180.0, 0) + np.arange(_HALF_WIDTH + 1) * _STEP, empty_last_column=False)


def test_merge_geographic_halves_joins_the_180_columns_despite_float_error():
    """The two 180 columns become one, at 0, so the grid is evenly spaced with no empty column."""
    result = _merge_geographic_halves(_EAST, _WEST)
    np.testing.assert_allclose(np.diff(result.x.values), _STEP)
    assert result.x.size == 2 * _HALF_WIDTH + 1
    assert result.x.values[_HALF_WIDTH] == pytest.approx(0.0, abs=1e-9)
    np.testing.assert_array_equal(result["data"].values, 100.0)


def test_merge_geographic_halves_raises_for_halves_on_different_grids():
    """Halves shifted by half a pixel can't be joined by pixel position."""
    west = _seam_half(-180.0 + (np.arange(_HALF_WIDTH + 1) + 0.5) * _STEP, empty_last_column=False)
    with pytest.raises(ValueError, match="Incompatible grids"):
        _merge_geographic_halves(_EAST, west)


def test_load_across_antimeridian_has_no_gap_where_both_halves_have_a_180_column():
    """The east half's empty column at 180 and the west half's -180 column must not leave a gap or duplicate."""
    geobox = _am_geobox()
    with patch("ldn.features.stac_load") as mock_load:
        mock_load.return_value.squeeze.side_effect = [_EAST, _WEST]
        items = [_item(179.0, 180.0, "EPSG:4326"), _item(-180.0, -179.0, "EPSG:4326")]
        result = load_across_antimeridian(items, geobox, "bilinear")
    assert result["data"].shape == geobox.shape
    np.testing.assert_array_equal(result["data"].values, 100.0)


@pytest.mark.parametrize("east_has_items", [True, False], ids=["east only", "west only"])
def test_load_across_antimeridian_loads_one_side_when_the_other_has_no_items(east_has_items):
    """Copernicus DEM has no tiles where it is all ocean, e.g. east of 180 on tile 066_023. That side is nodata."""
    geobox = _am_geobox()
    east, west = (_item(179.0, 180.0, "EPSG:4326"), _EAST), (_item(-180.0, -179.0, "EPSG:4326"), _WEST)
    item, half = east if east_has_items else west
    with patch("ldn.features.stac_load") as mock_load:
        mock_load.return_value.squeeze.return_value = half
        result = load_across_antimeridian([item], geobox, "bilinear")
    assert mock_load.call_args.args[0] == [item]
    assert result["data"].shape == geobox.shape
    # The loaded side has data and the other is nodata, split at the antimeridian (the middle of _am_geobox).
    loaded, empty = (slice(None, geobox.width // 2 - 1), slice(geobox.width // 2 + 1, None))
    if not east_has_items:
        loaded, empty = empty, loaded
    assert (result["data"].values[:, loaded] == 100.0).all()
    assert np.isnan(result["data"].values[:, empty]).all()


def _stac_items(n: int) -> list:
    """n placeholder STAC items, for code that only counts them before loading."""
    return [MagicMock() for _ in range(n)]


def _non_am_geobox() -> GeoBox:
    """A small EPSG:3832 geobox at 170E, 18S, away from the antimeridian."""
    x, y = Transformer.from_crs("EPSG:4326", "EPSG:3832", always_xy=True).transform(170.0, -18.0)
    return GeoBox.from_bbox((x - 150, y - 150, x + 150, y + 150), "EPSG:3832", resolution=30)


def _wgs84_dem(bbox: tuple[float, float, float, float], elevation: float) -> xr.Dataset:
    """Constant DEM on a 1 arcsecond WGS84 grid covering bbox, with a time dimension, as stac_load returns it."""
    geobox = GeoBox.from_bbox(bbox, "EPSG:4326", resolution=1 / 3600)
    return (xr_zeros(geobox, dtype="float32") + elevation).to_dataset(name="data").expand_dims(time=1)


class TestLoadDemTerrain:
    """_load_dem_terrain on real geoboxes with a constant DEM. Only the STAC search and stac_load (network) are mocked,
    so the native grid load, the antimeridian join, terrain and reprojection run for real."""

    @staticmethod
    def _run(geobox: GeoBox, items: list, dems: list[xr.Dataset]) -> tuple[xr.Dataset, MagicMock]:
        """Run _load_dem_terrain with stac_load returning dems in turn."""
        with (
            patch("ldn.features.PyStacClient.open"),
            patch("ldn.features.search_across_180", return_value=items),
            patch("ldn.features.stac_load", side_effect=dems) as stac_load,
        ):
            return _load_dem_terrain(geobox), stac_load

    @staticmethod
    def _assert_flat_terrain_on(result: xr.Dataset, geobox: GeoBox):
        """A constant 100 m DEM gives 100 m elevation and zero slope everywhere on the geobox."""
        assert set(result.data_vars) == {"elevation", "slope"}
        assert result.odc.geobox.shape == geobox.shape and result.odc.crs == geobox.crs
        np.testing.assert_array_equal(result["elevation"].values, 100.0)
        # Floating point coordinate spacing leaves ~1e-14 degrees of slope, not exactly 0.
        np.testing.assert_allclose(result["slope"].values, 0.0, atol=1e-9)

    @pytest.mark.parametrize("n,match", [(0, "No DEM items found"), (10, "Too many DEM items")])
    def test_raises_for_no_or_too_many_items(self, n, match):
        with pytest.raises(LdnError, match=match):
            self._run(_non_am_geobox(), _stac_items(n), [])

    def test_tile_loads_native_grid_limited_to_the_padded_tile(self):
        geobox = _non_am_geobox()
        padded = tuple(geobox.pad(2).footprint("EPSG:4326").boundingbox)
        result, stac_load = self._run(geobox, _stac_items(1), [_wgs84_dem(padded, 100.0)])
        kwargs = stac_load.call_args.kwargs
        assert kwargs["chunks"] == {} and "geobox" not in kwargs  # Native grid, lazy.
        assert kwargs["geopolygon"].contains(geobox.footprint("EPSG:4326"))
        self._assert_flat_terrain_on(result, geobox)

    def test_antimeridian_tile_loads_and_joins_both_sides(self):
        geobox = _am_geobox()
        items = [_item(179.0, 180.0, "EPSG:4326"), _item(-180.0, -179.0, "EPSG:4326")]
        east, west = bbox_across_180(geobox.pad(2))
        result, stac_load = self._run(geobox, items, [_wgs84_dem(east, 100.0), _wgs84_dem(west, 100.0)])
        assert stac_load.call_count == 2
        self._assert_flat_terrain_on(result, geobox)


# PrefixedS3ItemPath and build_pipeline_components


# Focal statistics - compared against scipy's generic_filter with NaN-aware numpy functions, a slow but independent
# calculation of the same windows (NaN outside the array, so edge windows only use in-bounds pixels).


def _reference(values: np.ndarray, function: Callable, size: int) -> np.ndarray:
    """Apply function to the size x size window around every pixel, ignoring pixels outside the array."""
    return generic_filter(values, function, size=size, mode="constant", cval=np.nan)


class TestFocalFeatures:
    @pytest.fixture
    def data(self) -> xr.Dataset:
        rng = np.random.default_rng(0)
        values = rng.uniform(0, 1, (9, 9)).astype(np.float32)
        values[2, 3] = values[6, 6] = np.nan
        return xr.Dataset({"ndvi": (("y", "x"), values)})

    @pytest.mark.parametrize("size", [3, 7])
    def test_mean_std_and_tpi_match_reference_ignoring_nan(self, data, size):
        values = data["ndvi"].values.astype("float64")
        names = [f"ndvi_mean_{size}", f"ndvi_std_{size}", f"ndvi_tpi_{size}"]
        result = _focal_features(data, names)
        mean = _reference(values, np.nanmean, size)
        np.testing.assert_allclose(result[names[0]].values, mean, rtol=1e-5)
        np.testing.assert_allclose(result[names[1]].values, _reference(values, np.nanstd, size), rtol=1e-4, atol=1e-6)
        np.testing.assert_allclose(result[names[2]].values, values - mean, rtol=1e-5, atol=1e-6)

    def test_window_with_no_valid_pixels_is_nan(self):
        values = np.ones((7, 7), dtype=np.float32)
        values[:4, :4] = np.nan
        result = _focal_features(xr.Dataset({"ndvi": (("y", "x"), values)}), ["ndvi_mean_3"])
        assert np.isnan(result["ndvi_mean_3"].values[1, 1])
        assert result["ndvi_mean_3"].values[3, 3] == pytest.approx(1.0)

    def test_outputs_are_float32_on_input_grid(self, data):
        result = _focal_features(data, ["ndvi_mean_7"])["ndvi_mean_7"]
        assert result.dtype == np.float32
        assert result.dims == data["ndvi"].dims and result.shape == data["ndvi"].shape


def test_focal_pad_covers_every_window():
    """Every feature's window fits in the padding, so tile edge pixels have complete windows."""
    assert all(int(name.rsplit("_", 1)[1]) // 2 <= FOCAL_PAD for name in FOCAL_FEATURES)


def test_crop_to_geobox_undoes_padding():
    """Data on a padded geobox crops back to exactly the unpadded geobox."""
    geobox = _non_am_geobox()
    data = xr_zeros(geobox.pad(FOCAL_PAD), dtype="float32").to_dataset(name="a")
    assert crop_to_geobox(data, geobox).odc.geobox == geobox
    assert crop_to_geobox(data, geobox.pad(FOCAL_PAD))["a"].shape == data["a"].shape


def test_crop_to_geobox_raises_for_another_pixel_grid():
    """A geobox half a pixel off the data's grid can't be cropped to."""
    geobox = _non_am_geobox()
    data = xr_zeros(geobox.pad(2), dtype="float32").to_dataset(name="a")
    with pytest.raises(ValueError, match="Incompatible grids"):
        crop_to_geobox(data, geobox.translate_pix(0.5, 0))
