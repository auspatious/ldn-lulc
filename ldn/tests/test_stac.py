import tomllib
from datetime import datetime
from importlib.metadata import version
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from pystac import Extent, SpatialExtent, TemporalExtent
from sklearn.ensemble import RandomForestClassifier

from ldn.stac import _installed_version, _model_link, _run_create_collection, model_stac_item


@pytest.mark.parametrize("dataset", ["geomad", "lulc"])
def test_collection_is_valid(dataset):
    """Collections validate against the STAC and extension schemas (fetched, so this needs network access)."""
    extent = Extent(SpatialExtent([[0, 0, 1, 1]]), TemporalExtent([[datetime(2020, 1, 1), None]]))
    collection = _run_create_collection(dataset, extent)
    collection.remove_links("root")
    collection.set_self_href("https://example.com/collection.json")
    collection.add_link(_model_link("dep-public-staging", "0-2-2"))
    collection.validate()


def test_model_stac_item_is_valid():
    """The model item validates against the STAC schema (fetched, so needs network access)."""
    features = pd.DataFrame({"red": [0.0, 1.0, 0.0, 1.0], "slope": [0.0, 0.0, 1.0, 1.0]})
    model = RandomForestClassifier(n_estimators=2, random_state=0).fit(features, np.array([1, 3, 1, 3]))
    metrics = {
        "training_data_years": ["2020", "2021"],
        "test_samples_per_class": {"x": np.int64(5)},
    }
    model_stac_item(model, "dep-public-staging", "0-2-2", metrics).validate()


def test_installed_version_appends_pinned_git_commit():
    """Git dependencies report the commit pinned in pyproject.toml, so STAC processing:software records it."""
    assert _installed_version("numpy") == np.__version__
    sources = tomllib.loads((Path(__file__).parents[2] / "pyproject.toml").read_text())["tool"]["uv"]["sources"]
    for name in ["dep-tools", "datacube-compute"]:
        assert _installed_version(name) == f"{version(name)}+{sources[name]['rev']}"
