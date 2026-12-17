# Commands for working with the grids, GeoMAD, training data, and LULC classification.

# Workflow for 2 regions writing to different buckets/paths:
# 1. Run GeoMAD for all tiles/years
# 2. Run index GeoMAD (STAC-Geoparquet)
# 3. Make training data for many tiles for 2020
# 4. Train a single model for both regions (in notebooks/training_data/1_Train_Model.ipynb)
# 5. Run LULC classification for all tiles/years
# 6. Run index LULC (STAC-Geoparquet)
# 7. Create collection JSONs per dataset
# 8. Visualisation app directly reads STAC-Geoparquets and COGs

# You need to manually set AWS_PROFILE first.
-include .env
export

DEP_STAGING_BUCKET ?= dep-public-staging
# DEP_PUBLIC_BUCKET ?= dep-public-data
SOURCE_COOP_BUCKET ?= us-west-2.opendata.source.coop

echo-env:
	@echo "AWS_PROFILE=$(AWS_PROFILE)"
	@echo "IMAGE_TAG=$(IMAGE_TAG)"
	@echo "COMMIT=$(COMMIT)"
	@echo "IMAGE_REPO=$(IMAGE_REPO)"

aws-login:
	unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_DEFAULT_REGION AWS_ENDPOINT_URL && \
	aws sso login --profile $(AWS_PROFILE)


GEOMAD_VERSION := $(shell python3 -c "from ldn.utils import GEOMAD_VERSION; print(GEOMAD_VERSION)")
LULC_VERSION := $(shell python3 -c "from ldn.utils import LULC_VERSION; print(LULC_VERSION)")

# Training and test tiles for both regions
TRAINING_TILES := $(shell python3 -c "from ldn.training_data import TRAINING_TILES; print(' '.join([f\"{t[0]}:{t[1]}:{list(t[2].keys())[0].replace(' ','_')}:{list(t[2].values())[0]}\" for t in TRAINING_TILES]))")

TRAINING_YEARS := $(shell python3 -c "from ldn.utils import TRAINING_DATA_YEARS; print(' '.join(TRAINING_DATA_YEARS))")
TEST_TILES := $(shell python3 -c "from ldn.training_data import TEST_TILES; print(' '.join([f\"{t[0]}:{t[1]}:{list(t[2].keys())[0].replace(' ','_')}:{list(t[2].values())[0]}\" for t in TEST_TILES]))")

DECIMATED ?= --no-decimated

# Get grid tiles - all
grid-get-tiles-all:
	ldn grid get-grid-tiles --format="gdf" --grids="all" --overwrite;

# List countries in grids
grid-list-countries-all:
	ldn grid list-countries --grids="all";

grid-list-countries-pacific:
	ldn grid list-countries --grids="pacific";

grid-list-countries-non-pacific:
	ldn grid list-countries --grids="non-pacific";

print-tasks-test-dep-staging:
	ldn print-tasks \
		--years="2000" \
		--region="pacific" \
		--geomad-version 0-3-1-test \
		--dataset geomad \
		--no-overwrite \
		--bucket $(DEP_STAGING_BUCKET);


# To test Antimeridian, use Pacific tiles:
# 065_020 (just before the antimeridian)
# 066_020 (crosses the antimeridian)
# 067_020 (just after the antimeridian)
geomad-test-dep-staging:
	for col in 064 065 066 067; do \
		for row in 020 021 022; do \
			ldn geomad run \
				--tile-id $${col}_$${row} \
				--region pacific \
				--year 2025 \
				--version 0-3-1-test \
				--collection-url-root="https://stac.staging.digitalearthpacific.io/collections" \
				--decimated \
				--output-bucket $(DEP_STAGING_BUCKET) \
				--no-overwrite; \
		done; \
	done;

index-geomad-test-dep-staging:
	ldn stac index \
	--dataset geomad \
	--geomad-version 0-3-1-test \
	--bucket $(DEP_STAGING_BUCKET);

# TODO: Collections in this repo are just for Source.Coop. DEP collections are controlled by dep-stac.
# collection-geomad-test-dep-staging:
# 	ldn stac create-collection \
# 	--dataset geomad \
# 	--geomad-version 0-3-1-test \
# 	--url-root="https://stac.staging.digitalearthpacific.io" \
# 	--bucket $(DEP_STAGING_BUCKET);


#### Training Data
# Geomad version: 0-2-1 in DEP staging and Source.Coop. 0-3-0 in DEP public.
# TODO: read from prod because it is more up-to-date than staging, should we use prod?
# Or read from and write to the same env?
# Training and test samples for a list of tiles (both regions), written to each region's LULC folder in TRAINING_BUCKET:
# dep_ls_lulc for the Pacific, ci_ls_lulc for non-Pacific (e.g. make training-data-generate
# TRAINING_BUCKET=$(SOURCE_COOP_BUCKET)).
# Pacific GeoMAD is read from dep_ls_geomad. Non-Pacific GeoMAD is read from the many-region index on Source.Coop.
TRAINING_BUCKET ?= $(DEP_STAGING_BUCKET)
# Usage: $(call generate_samples,<tiles>,<train|test>,<year>)
define generate_samples
	for site in $(1); do \
		tile_id=$$(echo $$site | cut -d: -f1); \
		region=$$(echo $$site | cut -d: -f2); \
		country_name=$$(echo $$site | cut -d: -f3 | tr '_' ' '); \
		country_code=$$(echo $$site | cut -d: -f4); \
		if [ "$$region" = pacific ]; then \
			geomad_args="--geomad-bucket $(DEP_STAGING_BUCKET)"; \
		else \
			geomad_args="--geomad-bucket $(SOURCE_COOP_BUCKET)"; \
		fi; \
		ldn training generate-training-data \
			--tile-id $$tile_id \
			--year $(3) \
			--region $$region \
			--country-name "$$country_name" \
			--country-code "$$country_code" \
			--geomad-version 0-2-1 \
			$$geomad_args \
			--output-bucket $(TRAINING_BUCKET) \
			--split $(2) \
			--no-overwrite; \
	done;
endef

training-data-generate:
	$(call generate_samples,$(TRAINING_TILES),train,2020)

training-data-generate-2021:
	$(call generate_samples,$(TRAINING_TILES),train,2021)

# Training samples for every year in TRAINING_DATA_YEARS, where at least 2 LULC products agree.
training-data-generate-years:
	$(foreach year,$(TRAINING_YEARS),$(call generate_samples,$(TRAINING_TILES),train,$(year)))

#### Make the model using ldn-lulc/notebooks/1_Train_Model.ipynb

# Frozen held-out test set. Never train on this. Written to each region's LULC folder in TRAINING_BUCKET, in test_data/.
test-data-generate:
	$(call generate_samples,$(TEST_TILES),test,2020)


# TODO: Should there also be test data for other years besides 2020?


###### LULC Classification

print-tasks-lulc-2000-non-pacific:
	ldn print-tasks \
		--years="2000" \
		--region="non-pacific" \
		--geomad-version 0-2-1 \
		--dataset lulc \
		--no-overwrite \
		--bucket $(DEP_STAGING_BUCKET);


# Classify

# Classify all test tiles for 2020, the year of the test labels (score with notebooks/LULC_Testing/LULC_Test.ipynb).
# Pacific GeoMAD is read from dep_ls_geomad and written to dep_ls_lulc. Non-Pacific GeoMAD is read from the
# many-region index on Source.Coop and written to ci_ls_lulc.
# Use local model to avoid ~580 MB download from S3 per tile
lulc-predict-test:
	for site in $(TEST_TILES); do \
		tile_id=$$(echo $$site | cut -d: -f1); \
		region=$$(echo $$site | cut -d: -f2); \
		if [ "$$region" = pacific ]; then \
			geomad_args="--geomad-bucket $(DEP_STAGING_BUCKET)"; \
		else \
			geomad_args="--geomad-bucket $(SOURCE_COOP_BUCKET)"; \
		fi; \
		for year in 2020; do \
			ldn lulc run \
				--tile-id $$tile_id \
				--year $$year \
				--region $$region \
				--version 0-2-2 \
				--geomad-version 0-2-1 \
				$$geomad_args \
				--output-bucket $(DEP_STAGING_BUCKET) \
				--model-path="/Users/wj/Projects/ldn-lulc/ldn-lulc/ldn/models/0-2-2/lulc_random_forest_model.joblib" \
				--no-overwrite; \
		done; \
	done;


# One index of both regions, in dep_ls_lulc.
index-lulc-test-dep-staging:
	ldn stac index \
	--dataset lulc \
	--lulc-version 0-2-2 \
	--bucket $(DEP_STAGING_BUCKET);


collection-lulc:
	ldn stac create-collection \
	--dataset lulc \
	--lulc-version 0-2-2-test \
	--bucket $(SOURCE_COOP_BUCKET);

#### End-to-end tests
# Manual checks: decimated tiles with a throwaway version, through GeoMAD, its index, LULC and its index.
E2E_VERSION ?= e2e-$(USER)-0-3-0
E2E_PACIFIC_TILE ?= 066_021
E2E_NON_PACIFIC_TILE ?= 119_126
# Set to --overwrite to run again over existing outputs.
E2E_OVERWRITE ?=
E2E_ARGS = --year 2020 --decimated --version $(E2E_VERSION) $(E2E_OVERWRITE)
E2E_PACIFIC = --tile-id $(E2E_PACIFIC_TILE) --region pacific $(E2E_ARGS)
E2E_NON_PACIFIC = --tile-id $(E2E_NON_PACIFIC_TILE) --region non-pacific $(E2E_ARGS)
# TODO: Remove once model 0-2-2 is published (the default --model-path).
E2E_MODEL = --model-path $(CURDIR)/ldn/models/0-2-2/lulc_random_forest_model.joblib

# Needs AWS_PROFILE set to a DEP staging SSO profile. DEP buckets only hold the Pacific.
e2e-dep-staging:
	ldn geomad run $(E2E_PACIFIC) --output-bucket $(DEP_STAGING_BUCKET)
	ldn stac index --dataset geomad --geomad-version $(E2E_VERSION) --bucket $(DEP_STAGING_BUCKET)
	ldn lulc run $(E2E_PACIFIC) $(E2E_MODEL) --geomad-version $(E2E_VERSION) \
		--geomad-bucket $(DEP_STAGING_BUCKET) --output-bucket $(DEP_STAGING_BUCKET)
	ldn stac index --dataset lulc --lulc-version $(E2E_VERSION) --bucket $(DEP_STAGING_BUCKET)

e2e-dep-staging-clean:
	aws s3 rm --recursive s3://$(DEP_STAGING_BUCKET)/dep_ls_geomad/$(E2E_VERSION)/
	aws s3 rm --recursive s3://$(DEP_STAGING_BUCKET)/dep_ls_lulc/$(E2E_VERSION)/

# Needs AWS_PROFILE set to a SourceCoopDataWriter SSO profile. This writes to the public production bucket.
# One tile per region, because the index needs items in both.
e2e-source-coop:
	ldn geomad run $(E2E_PACIFIC) --output-bucket $(SOURCE_COOP_BUCKET)
	ldn geomad run $(E2E_NON_PACIFIC) --output-bucket $(SOURCE_COOP_BUCKET)
	ldn stac index --dataset geomad --geomad-version $(E2E_VERSION) --bucket $(SOURCE_COOP_BUCKET)
	ldn lulc run $(E2E_PACIFIC) $(E2E_MODEL) --geomad-version $(E2E_VERSION) \
		--geomad-bucket $(SOURCE_COOP_BUCKET) --output-bucket $(SOURCE_COOP_BUCKET)
	ldn lulc run $(E2E_NON_PACIFIC) $(E2E_MODEL) --geomad-version $(E2E_VERSION) \
		--geomad-bucket $(SOURCE_COOP_BUCKET) --output-bucket $(SOURCE_COOP_BUCKET)
	ldn stac index --dataset lulc --lulc-version $(E2E_VERSION) --bucket $(SOURCE_COOP_BUCKET)

e2e-source-coop-clean:
	for path in geomad-sids/dep_ls_geomad geomad-sids/ci_ls_geomad geomad-sids/ls_geomad \
		lulc-sids/dep_ls_lulc lulc-sids/ci_ls_lulc lulc-sids/ls_lulc; do \
		aws s3 rm --recursive s3://$(SOURCE_COOP_BUCKET)/auspatious/$$path/$(E2E_VERSION)/; \
	done


# Copy a few LULC tiles to GCS, then register them as COG-backed GEE assets. See gee/README.md.
gee-copy:
	python gee/copy_aws_to_gcp.py;

gee-register:
	python gee/register_gee_assets.py;

###### Country mosaics
# One COG per band and a STAC item per country and year, clipped to the buffered country. Read from and written next to
# the bucket's index, e.g. https://data.source.coop/auspatious/lulc-sids/ls_lulc/0-3-0/ls_lulc.parquet.

print-mosaic-tasks-lulc-source-coop:
	ldn mosaic print-tasks \
	--years 2020 \
	--countries all \
	--dataset lulc \
	--version 0-3-0 \
	--bucket $(SOURCE_COOP_BUCKET) \
	--no-overwrite;

mosaic-lulc-source-coop:
	ldn mosaic run \
	--country FJI \
	--year 2020 \
	--dataset lulc \
	--version 0-3-0 \
	--resolution 120 \
	--bucket $(SOURCE_COOP_BUCKET) \
	--no-overwrite;

# Visualisation app.
viz-install:
	cd viz && pnpm install;

viz-dev:
	cd viz && pnpm dev;

viz-build:
	cd viz && pnpm build;

# Check formatting, lint and types, or apply fixes.
viz-lint:
	cd viz && pnpm lint && pnpm typecheck;

viz-format:
	cd viz && pnpm format;
