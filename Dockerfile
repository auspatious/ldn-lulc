# A system GDAL to build fiona (imported by dep_tools.aws), which has no Python 3.14 wheels.
FROM ghcr.io/osgeo/gdal:ubuntu-small-3.13.1 AS base

RUN apt-get update && apt-get install -y \
    python3-dev python3-pip python3-venv git curl build-essential pkg-config \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

ENV CARGO_HOME="/usr/local/cargo" RUSTUP_HOME="/usr/local/rustup"
ENV PATH="$CARGO_HOME/bin:$PATH"
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable --profile minimal

COPY --from=ghcr.io/astral-sh/uv:0.10.4 /uv /uvx /usr/local/bin/
ENV UV_PROJECT_ENVIRONMENT=/code/.venv UV_LINK_MODE=copy
WORKDIR /code

COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-install-project --no-dev
RUN rustup self uninstall -y && rm -rf /usr/local/cargo /usr/local/rustup

COPY . .
RUN uv sync --locked --no-dev
ENV PATH="/code/.venv/bin:$PATH"

# ---- test stage: adds dev deps on top of the production layer ----
FROM base AS test
RUN uv sync --locked --group dev
CMD ["uv", "run", "pytest", "ldn/tests/", "-v"]

# ---- final stage = base, i.e. production image with no dev deps ----
FROM base AS final
# dep-tools records these in each STAC item's processing:software and processing:version.
ARG IMAGE_TAG
ARG COMMIT
ENV IMAGE_TAG=$IMAGE_TAG COMMIT=$COMMIT IMAGE_REPO=https://github.com/auspatious/ldn-lulc/tree/$COMMIT/
RUN ldn --help
