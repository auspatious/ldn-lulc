import numpy as np
import xarray as xr

from ldn.geomad import HIGH, LANDSAT_BANDS, LOW, MEDIUM, GeoMADProcessor, QaConfidence, QaFlag, mask_clouds

EXPECTED_BANDS = [
    "nir08",
    "red",
    "green",
    "blue",
    "swir16",
    "swir22",
    "smad",
    "bcmad",
    "emad",
    "count",
]


def _make_landsat_input(n_times: int, size: int) -> xr.Dataset:
    """Build a tiny multi-timestep Landsat-like dataset with all required bands."""
    coords = {
        "time": np.array([f"2020-0{i + 1}-15" for i in range(n_times)], dtype="datetime64[ns]"),
        "y": np.arange(size, dtype="float64"),
        "x": np.arange(size, dtype="float64"),
    }
    rng = np.random.default_rng(42)
    data_vars = {}
    for band in LANDSAT_BANDS:
        if band in ("qa_pixel", "qa_radsat"):
            data_vars[band] = (
                ["time", "y", "x"],
                np.zeros((n_times, size, size), dtype="uint16"),
            )
        else:
            data_vars[band] = (
                ["time", "y", "x"],
                rng.integers(7273, 43636, size=(n_times, size, size), dtype="uint16"),
            )
    return xr.Dataset(data_vars, coords=coords)


def test_geomad_processor_output_has_expected_bands_nodata_and_dtype() -> None:
    """GeoMADProcessor output must contain exactly EXPECTED_BANDS, and the correct nodata value and dtype."""
    input_ds = _make_landsat_input(n_times=3, size=4)

    processor = GeoMADProcessor(
        year="2020",
        min_timesteps=3,
        geomad_options={"num_threads": 4, "work_chunks": (1000, 1000), "maxiters": 1000},
        drop_vars=["qa_pixel", "qa_radsat"],
    )
    result = processor.process(input_ds)

    assert set(result.data_vars) == set(EXPECTED_BANDS)
    assert result["red"].attrs["nodata"] == 0
    assert result["red"].dtype == np.uint16
    assert result["count"].attrs["nodata"] == 9999
    assert result["count"].dtype == np.uint16
    assert np.isnan(result["emad"].attrs["nodata"])
    assert result["emad"].dtype == np.float32
    props = result.attrs["stac_properties"]
    assert (props["start_datetime"], props["datetime"], props["end_datetime"]) == (
        "2020-01-01T00:00:00Z",
        "2020-06-30T00:00:00Z",
        "2020-12-31T23:59:59Z",
    )


def _qa_value(
    *flags: QaFlag,
    cloud: int = LOW,
    shadow: int = LOW,
    snow: int = LOW,
    cirrus: int = LOW,
) -> int:
    """Pack QA_PIXEL flags and confidences into a uint16 qa_pixel value."""
    value = sum(1 << f for f in flags)
    for conf, level in [
        (QaConfidence.CLOUD, cloud),
        (QaConfidence.CLOUD_SHADOW, shadow),
        (QaConfidence.SNOW, snow),
        (QaConfidence.CIRRUS, cirrus),
    ]:
        value |= level << conf
    return value


CLEAR_LAND = _qa_value(QaFlag.CLEAR)


def test_mask_clouds_per_class_defaults_and_immutability() -> None:
    """Default per-class QA_PIXEL mask filters configured flags, spares unconfigured ones, and does not mutate input."""
    assert CLEAR_LAND == 0b0101_0101_0100_0000

    ds = _make_landsat_input(n_times=1, size=16)
    for band in ds.data_vars:
        if band not in ("qa_pixel", "qa_radsat"):
            ds[band].values[:] = 10000

    ds["qa_pixel"].values[:] = CLEAR_LAND
    ds["qa_pixel"].values[0, 0, 0] = _qa_value(QaFlag.FILL, cloud=0, shadow=0, snow=0, cirrus=0)
    ds["qa_pixel"].values[0, 0, 1] = _qa_value(QaFlag.CIRRUS)  # masked
    ds["qa_pixel"].values[0, 0, 2] = _qa_value(QaFlag.SNOW)  # masked
    ds["qa_pixel"].values[0, 0, 3] = _qa_value(QaFlag.CLEAR, cloud=MEDIUM)  # masked
    ds["qa_pixel"].values[0, 1, 1] = _qa_value(QaFlag.CLEAR, cirrus=MEDIUM)  # not masked by default
    ds["qa_pixel"].values[0, 8, 8] = _qa_value(QaFlag.CLOUD_SHADOW)  # masked and dilated by 2 px

    original_red = ds["red"].values.copy()
    masked = mask_clouds(ds.chunk({"time": 1})).compute()

    assert np.array_equal(ds["red"].values, original_red)
    assert masked["red"].dtype == np.uint16
    assert np.array_equal(masked["qa_pixel"].values, ds["qa_pixel"].values)
    assert masked["red"].values[0, 0, 0] == 0
    assert masked["red"].values[0, 0, 1] == 0
    assert masked["red"].values[0, 0, 2] == 0
    assert masked["red"].values[0, 0, 3] == 0
    assert masked["red"].values[0, 1, 1] == 10000
    assert masked["red"].values[0, 8, 8] == 0
    assert masked["red"].values[0, 8, 10] == 0
    assert masked["red"].values[0, 8, 11] == 10000
    assert masked["red"].values[0, 2, 2] == 10000


def test_mask_clouds_2d_morphology_stays_lazy_and_does_not_bleed_across_time() -> None:
    """Morphology on time=1 Dask chunks dilates within a scene without bleeding across dates or triggering compute."""
    ds = _make_landsat_input(n_times=2, size=32)
    for band in ds.data_vars:
        if band not in ("qa_pixel", "qa_radsat"):
            ds[band].values[:] = 10000
    ds["qa_pixel"].values[:] = CLEAR_LAND
    ds["qa_pixel"].values[0, 10:20, 10:20] = _qa_value(QaFlag.CLOUD, cloud=HIGH)  # cloud on t=0 only

    lazy_ds = ds.chunk({"time": 1, "y": 32, "x": 32})
    masked_lazy = mask_clouds(lazy_ds)
    assert masked_lazy["red"].chunks is not None

    masked = masked_lazy.compute()
    assert int((masked["red"].values[0] == 0).sum()) > 100
    assert int((masked["red"].values[1] == 0).sum()) == 0


def test_mask_clouds_masks_saturated_and_blue_white_cloud() -> None:
    """Saturated pixels (qa_radsat != 0) and bright flat white pixels are masked even when QA_PIXEL is clear."""
    ds = _make_landsat_input(n_times=1, size=16)
    for band in ds.data_vars:
        if band not in ("qa_pixel", "qa_radsat"):
            ds[band].values[:] = 10000
    ds["qa_pixel"].values[:] = CLEAR_LAND

    # Pixel (0, 0): saturated
    ds["qa_radsat"].values[0, 0, 0] = 1
    # Pixel (0, 1): hard white cloud (DN 25000 -> reflectance ~0.49, whiteness 0.0)
    for b in ("red", "green", "blue"):
        ds[b].values[0, 0, 1] = 25000

    masked = mask_clouds(ds.chunk({"time": 1})).compute()
    assert masked["red"].values[0, 0, 0] == 0
    assert masked["red"].values[0, 0, 1] == 0
    assert masked["red"].values[0, 1, 1] == 10000

    unmasked = mask_clouds(ds.chunk({"time": 1}), mask_saturated=False, mask_blue_white_cloud=False).compute()
    assert unmasked["red"].values[0, 0, 0] == 10000
    assert unmasked["red"].values[0, 0, 1] == 25000
