# Visualisation features

Keep these working when adding features.

Implemented:

- Display GeoMAD (render bottom) and LULC (render top) COGs directly in the browser. List from STAC-Geoparquet files.
- Display LULC legend.
- For each layer have an opacity (slider) and visibility (checkbox) control. Default to both visible, both 100% opaque.
- Allow user to select year to visualise.
- Allow user to swipe/compare different datasets, versions of the same dataset, and years. Both sides render on one map, each clipped to its side of the divider.
- Store layer config and map view in URL parameters so the map view can be shared.
- Render with nearest resampling so pixels show real data values.
- Render COGs that span or are near the antimeridian (deck.gl-raster 0.9).
- Add tiles GeoJSON layer (below raster data).

Planned:

- Add basemap switcher. Default to positron.
