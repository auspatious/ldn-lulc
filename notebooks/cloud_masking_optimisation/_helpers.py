"""Shared summary, plotting, and temporary single-obs GeoMAD helpers for cloud masking optimisation."""

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from datacube_compute import geomedian_with_mads as _geomedian_with_mads
from xarray import Dataset


def geomedian_with_mads(ds: Dataset, **geomad_options) -> Dataset:
    """Drop-in geomedian_with_mads filling count == 1 reflectance while waiting for datacube-compute#14."""
    drop = [v for v in ("qa_pixel", "qa_radsat") if v in ds.data_vars]
    clean = ds.drop_vars(drop) if drop else ds
    gm = _geomedian_with_mads(clean, **geomad_options)
    single = gm["count"] == 1
    single_obs = clean.max(dim="time")
    filled = {}
    for band in clean.data_vars:
        filled[band] = gm[band].where(~single, other=single_obs[band])
        filled[band].attrs = gm[band].attrs
    return gm.assign(filled)


def _valid_mask(ds: Dataset) -> np.ndarray:
    valid = ds["red"].values != 0
    if "count" in ds.data_vars:
        cnt = ds["count"].values
        cnt_nd = ds["count"].attrs.get("nodata", 0)
        valid = valid & (cnt > 0) & (cnt != cnt_nd)
    return valid


def to_rgb_display(ds: Dataset, vmin: float = 7200, vmax: float = 12000) -> np.ndarray:
    rgb = np.stack([ds["red"].values, ds["green"].values, ds["blue"].values], axis=-1).astype(np.float32)
    nodata = ds["red"].values == 0
    scaled = np.clip((rgb - vmin) / (vmax - vmin), 0.0, 1.0)
    scaled[nodata] = 0.0
    return scaled


def summarize_variants(geomads: dict[str, Dataset], baseline_key: str) -> pd.DataFrame:
    rows = []
    for name, ds in geomads.items():
        valid = _valid_mask(ds)
        cnt = np.where(valid, ds["count"].values.astype(np.float64), 0.0)
        valid_cnt = cnt[valid]
        rows.append(
            {
                "variant": name,
                "nodata_pct": float((~valid).mean() * 100.0),
                "mean_count": float(cnt.mean()),
                "median_count": float(np.median(cnt)),
                "p10_count": float(np.percentile(cnt, 10)),
                "min_valid_count": int(valid_cnt.min()) if valid_cnt.size else 0,
            }
        )

    df = pd.DataFrame(rows)
    base = df.loc[df["variant"] == baseline_key].iloc[0]
    df["delta_nodata_pct"] = df["nodata_pct"] - base["nodata_pct"]
    df["delta_mean_count"] = df["mean_count"] - base["mean_count"]
    return df[
        [
            "variant",
            "nodata_pct",
            "delta_nodata_pct",
            "mean_count",
            "delta_mean_count",
            "median_count",
            "p10_count",
            "min_valid_count",
        ]
    ]


def plot_composites(
    geomads: dict[str, Dataset],
    title: str = "",
    vmin: float = 7200,
    vmax: float = 12000,
) -> plt.Figure:
    names = list(geomads.keys())
    n = len(names)
    max_cnt = max(int(np.where(_valid_mask(ds), ds["count"].values, 0).max()) for ds in geomads.values())
    max_cnt = max(max_cnt, 1)

    fig, axes = plt.subplots(2, n, figsize=(4.2 * n, 7.8), squeeze=False, constrained_layout=True)
    for j, name in enumerate(names):
        ds = geomads[name]
        valid = _valid_mask(ds)
        cnt = np.where(valid, ds["count"].values, 0)

        axes[0, j].imshow(to_rgb_display(ds, vmin=vmin, vmax=vmax))
        axes[0, j].set_title(f"{name}\nnodata={100 * (~valid).mean():.1f}%")

        im_cnt = axes[1, j].imshow(cnt, cmap="Greys_r", vmin=0, vmax=max_cnt)
        axes[1, j].set_title(f"count (mean={cnt.mean():.1f})")

        for r in range(2):
            axes[r, j].set_xticks([])
            axes[r, j].set_yticks([])

    axes[0, 0].set_ylabel("RGB")
    axes[1, 0].set_ylabel("count")
    fig.colorbar(im_cnt, ax=axes[1, :].tolist(), fraction=0.015, pad=0.01, label="clear observations")
    if title:
        fig.suptitle(title, fontsize=13)
    return fig
