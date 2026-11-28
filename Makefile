PYTHON        ?= python3.13
VENV          ?= .venv
PY            := $(VENV)/bin/python
EMULATOR_PORT ?= 8085
EMULATOR_IMAGE ?= gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators

.PHONY: help setup test test-emulator lint format emulator clean

help: ## Show available targets
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

setup: $(PY) ## Create .venv and install the package with dev dependencies
$(PY): pyproject.toml
	$(PYTHON) -m venv $(VENV)
	$(PY) -m pip install --quiet --upgrade pip
	$(PY) -m pip install --quiet -e '.[dev]'
	@touch $(PY)

test: setup ## Run the unit tests (emulator tests are skipped)
	$(PY) -m pytest -q

test-emulator: setup ## Run all tests against the emulator started by `make emulator`
	PUBSUB_EMULATOR_HOST=localhost:$(EMULATOR_PORT) $(PY) -m pytest -q

lint: setup ## Check style and common bugs
	$(VENV)/bin/ruff check src tests
	$(VENV)/bin/ruff format --check src tests

format: setup ## Fix style
	$(VENV)/bin/ruff check --fix src tests
	$(VENV)/bin/ruff format src tests

emulator: ## Start the Pub/Sub emulator in Docker on EMULATOR_PORT
	docker run --rm -p $(EMULATOR_PORT):8085 $(EMULATOR_IMAGE) \
		gcloud beta emulators pubsub start --host-port=0.0.0.0:8085

clean: ## Remove the venv and caches
	rm -rf $(VENV) .pytest_cache .ruff_cache build dist src/*.egg-info
