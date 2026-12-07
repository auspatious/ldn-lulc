# ---- build stage: the environment, with toolchains the final image doesn't need ----
# The base is pinned by digest, which Dependabot updates. The final stage must use the same one.
FROM python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7 AS build

# Rust and a C toolchain build datacube-compute, and git installs the git dependencies.
RUN apt-get update && apt-get install -y --no-install-recommends \
    git curl build-essential pkg-config \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

ENV CARGO_HOME="/usr/local/cargo" RUSTUP_HOME="/usr/local/rustup"
ENV PATH="$CARGO_HOME/bin:$PATH"
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable --profile minimal

COPY --from=ghcr.io/astral-sh/uv:0.10.4 /uv /uvx /usr/local/bin/
ENV UV_PROJECT_ENVIRONMENT=/code/.venv UV_LINK_MODE=copy
WORKDIR /code

# uv's cache is a cache mount, so it isn't in any layer.
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-install-project --no-dev

COPY . .
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-dev
ENV PATH="/code/.venv/bin:$PATH"

# ---- test stage: adds dev deps on top of the build stage ----
FROM build AS test
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --group dev
CMD ["uv", "run", "pytest", "ldn/tests/", "-v"]

# ---- final stage: the production image, with only the code and its environment ----
FROM python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7 AS final
# fiona's wheel uses the system libexpat.
RUN apt-get update && apt-get install -y --no-install-recommends libexpat1 \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
WORKDIR /code
COPY --from=build /code /code
ENV PATH="/code/.venv/bin:$PATH"
# dep-tools records these in each STAC item's processing:software and processing:version.
ARG IMAGE_TAG
ARG COMMIT
ENV IMAGE_TAG=$IMAGE_TAG COMMIT=$COMMIT IMAGE_REPO=https://github.com/auspatious/ldn-lulc/tree/$COMMIT/
RUN ldn --help
