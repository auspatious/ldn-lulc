# Land Use/Land Cover for Small Island Developing States

Annual 30 m land use/land cover (LULC) maps for Small Island Developing States (SIDS) and the Pacific Community (SPC)'s countries/territories for 2000-2025. Each pixel has one of 7 classes. The maps are made from Landsat [GeoMAD](https://source.coop/auspatious/geomad-sids) mosaics with a random forest model.

**Created by:** [Auspatious](https://auspatious.com/)

**Code:** https://github.com/auspatious/ldn-lulc

**License:** [Creative Commons BY](https://creativecommons.org/licenses/by/4.0/)

**Visualisation app:** https://auspatious.github.io/ldn-lulc

---

## Dataset Summary

| Property | Value |
| - | - |
| Spatial resolution  | 30 m |
| Temporal coverage   | 2000-2025 |
| Temporal resolution | Annual |
| Input data          | Landsat GeoMAD 0-2-1, Copernicus DEM GLO-30 |
| Classes             | 7 |
| Format              | Cloud-Optimized GeoTIFF |
| Metadata            | Spatio-Temporal Asset Catalog (STAC) |
| Countries/territories | 60 |
| Regions             | 2 |
| Grid tiles          | 817 |
| Version             | 0-3-0 |

---

## Area of Interest

Coverage includes:

- [Small Island Developing States](https://www.un.org/ohrlls/content/about-small-island-developing-states)
- [Pacific Community (SPC)'s countries/territories](https://en.wikipedia.org/wiki/Pacific_Community#Membership)

Many countries/territories belong to both groups. They are placed in the Pacific region.

#### Pacific (22)

- American Samoa `ASM`
- Cook Islands `COK`
- Fiji `FJI`
- French Polynesia `PYF`
- Guam `GUM`
- Kiribati `KIR`
- Marshall Islands `MHL`
- Micronesia `FSM`
- Nauru `NRU`
- New Caledonia `NCL`
- Niue `NIU`
- Northern Mariana Islands `MNP`
- Palau `PLW`
- Papua New Guinea `PNG`
- Pitcairn Islands `PCN`
- Samoa `WSM`
- Solomon Islands `SLB`
- Tokelau `TKL`
- Tonga `TON`
- Tuvalu `TUV`
- Vanuatu `VUT`
- Wallis and Futuna `WLF`

#### Non-Pacific (38)

- Anguilla `AIA`
- Antigua and Barbuda `ATG`
- Aruba `ABW`
- Bahamas `BHS`
- Barbados `BRB`
- Belize `BLZ`
- Bermuda `BMU`
- British Virgin Islands `VGB`
- Cabo Verde `CPV`
- Cayman Islands `CYM`
- Comoros `COM`
- Cuba `CUB`
- Curaçao `CUW`
- Dominica `DMA`
- Dominican Republic `DOM`
- Grenada `GRD`
- Guadeloupe `GLP`
- Guinea-Bissau `GNB`
- Guyana `GUY`
- Haiti `HTI`
- Jamaica `JAM`
- Maldives `MDV`
- Martinique `MTQ`
- Mauritius `MUS`
- Montserrat `MSR`
- Puerto Rico `PRI`
- Saint Kitts and Nevis `KNA`
- Saint Lucia `LCA`
- Saint Vincent and the Grenadines `VCT`
- Seychelles `SYC`
- Singapore `SGP`
- Sint Maarten `SXM`
- Suriname `SUR`
- São Tomé and Príncipe `STP`
- Timor-Leste `TLS`
- Trinidad and Tobago `TTO`
- Turks and Caicos Islands `TCA`
- Virgin Islands, U.S. `VIR`

---

## Regions & Grids

The data uses the same grids as GeoMAD. There are two grids because the Pacific crosses the antimeridian, where a single EPSG:6933 grid would break.

| Region | Countries/Territories | Grid tiles | Grid GeoJSON | Output | CRS |
| --- | --- | --- | --- | --- | --- |
| Pacific | 22 | 517 | [sids_pacific_tiles.geojson](https://github.com/auspatious/ldn-lulc/blob/main/ldn/sids_pacific_tiles.geojson) | [dep_ls_lulc](https://source.coop/auspatious/lulc-sids/dep_ls_lulc) | EPSG:3832 |
| Non-Pacific | 38 | 300 | [sids_non_pacific_tiles.geojson](https://github.com/auspatious/ldn-lulc/blob/main/ldn/sids_non_pacific_tiles.geojson) | [ci_ls_lulc](https://source.coop/auspatious/lulc-sids/ci_ls_lulc) | EPSG:6933 |

---

## Products

Files are Cloud-Optimized GeoTIFFs, stored by version, grid index and year (`version/x/y/year`). Example:

```
https://data.source.coop/auspatious/lulc-sids/ci_ls_lulc/0-3-0/127/132/2020/ci_ls_lulc_127_132_2020_classification.tif
```

Each tile and year has a STAC item JSON that lists all its files, e.g.
```
https://data.source.coop/auspatious/lulc-sids/ci_ls_lulc/0-3-0/127/132/2020/ci_ls_lulc_127_132_2020.stac-item.json
```

### Classes

| Value | Class |
| - | - |
| 1 | Tree cover |
| 2 | Grassland |
| 3 | Cropland |
| 4 | Wetland |
| 5 | Built-up |
| 6 | Water |
| 7 | Other |
| 255 | No data |

The full typology is [here](https://github.com/auspatious/ldn-lulc/blob/main/typology/typology.md).

### Bands

| Band | Type | Description |
| - | - | - |
| classification | uint8 | The most likely class. No data (255) where there is no input data, or where the model is less than 30% sure. |
| probability_1 to probability_7 | uint8 | The model's probability (0-100) for each class. The number is the class value. |
| gap_filled | int8 | Where a pixel was filled from another year, the number of years away (e.g. -1 is the year before). 0 where not filled. |

Each item also has a `thumbnail` and a `source-items` file that lists the GeoMAD items used.

---

## Applications

The maps are for land cover change and Land Degradation Neutrality calculations for [UN SDG Indicator 15.3.1](https://sdgs.unep.org/article/sdg-indicator-1531) (the proportion of land that is degraded over total land area).

---

## Method

1. **Training data.** Three global LULC products are changed to our 7 classes: ESA WorldCover, ESA CCI Land Cover and Impact Observatory Annual LULC. Training samples come from pixels where at least 2 products agree, in 2020 and 2021.
2. **Features.** For each pixel, the model uses GeoMAD reflectance and MAD bands, spectral indices (e.g. NDVI, MNDWI), terrain from Copernicus DEM, and statistics of nearby pixels.
3. **Model.** A random forest is trained on the samples. Whole tiles are held out to test it.
4. **Prediction.** The model classifies every tile and year. If GeoMAD has no data for a pixel, it is filled from the nearest year with data, up to 2 years away. The `gap_filled` band shows where.

The model, its training data and its scores are in the [models folder](https://source.coop/auspatious/lulc-sids/ls_lulc/models).

---

## Quality

Some areas have no data. Very cloudy places, such as parts of Fiji, can lack clear Landsat data in some years, even after gap filling. Use the probability bands to see where the model is less sure.

---

## Data Access

The data is on Source Cooperative: https://source.coop/auspatious/lulc-sids. The 2 regions are subfolders.

### STAC GeoParquet Index

One index covers both regions:

```
https://data.source.coop/auspatious/lulc-sids/ls_lulc/0-3-0/ls_lulc.parquet
```

You can search it directly without downloading the whole catalog. Use this Python code to search, load and show the data.

### Search the Index

```python
from odc.stac import load
from pystac import Item
from rustac import search_sync

url = "https://data.source.coop/auspatious/lulc-sids/ls_lulc/0-3-0/ls_lulc.parquet"
bbox = [166.0, -22.5, 167.0, -21.5]  # Part of New Caledonia

items = [Item.from_dict(doc) for doc in search_sync(url, bbox=bbox, datetime="2023")]
print(f"Found {len(items)} items")
```

### Load with odc-stac

```python
ds = load(items, bands=["classification"], chunks={}, bbox=bbox)  # Lazy load
```

### Visualise on an interactive map

```python
from matplotlib.colors import ListedColormap

# Colours for classes 1 to 7, in order
cmap = ListedColormap(["#006400", "#ffff4c", "#f096ff", "#0096a0", "#fa0000", "#0064c8", "#b4b4b4"])
ds.classification.odc.explore(cmap=cmap, vmin=1, vmax=7)
```
