import pytest

from ldn.pipeline import PROVENANCE_ENV_VARS


@pytest.fixture(autouse=True)
def provenance_env(monkeypatch):
    """The image provenance that GeoMAD and LULC runs require, as the Docker image sets it."""
    for name in PROVENANCE_ENV_VARS:
        monkeypatch.setenv(name, "test")
