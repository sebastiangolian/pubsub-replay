PYTHON        ?= python3.13
VENV          ?= .venv
PY            := $(VENV)/bin/python
EMULATOR_PORT ?= 8085
EMULATOR_NAME ?= pubsub-replay-emulator
EMULATOR_IMAGE ?= gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators
EMULATOR_CMD  := gcloud beta emulators pubsub start --host-port=0.0.0.0:8085
# The emulator answers a plain GET as soon as it accepts requests.
EMULATOR_READY = curl -fs -o /dev/null http://localhost:$(EMULATOR_PORT)

.PHONY: help setup test test-emulator lint format emulator emulator-up emulator-down clean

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

test-emulator: setup ## Run all tests, on a running emulator or on one started just for them
	@started=; \
	if ! $(EMULATOR_READY); then $(MAKE) --no-print-directory emulator-up || exit 1; started=yes; fi; \
	PUBSUB_EMULATOR_HOST=localhost:$(EMULATOR_PORT) $(PY) -m pytest -q; result=$$?; \
	if [ -n "$$started" ]; then $(MAKE) --no-print-directory emulator-down; fi; \
	exit $$result

lint: setup ## Check style, common bugs and types
	$(VENV)/bin/ruff check src tests
	$(VENV)/bin/ruff format --check src tests
	$(VENV)/bin/mypy

format: setup ## Fix style
	$(VENV)/bin/ruff check --fix src tests
	$(VENV)/bin/ruff format src tests

emulator: ## Run the Pub/Sub emulator in Docker on EMULATOR_PORT, in this terminal
	docker run --rm -p $(EMULATOR_PORT):8085 $(EMULATOR_IMAGE) $(EMULATOR_CMD)

emulator-up: ## Start the emulator in the background and wait until it answers
	@docker run --rm --detach --name $(EMULATOR_NAME) -p $(EMULATOR_PORT):8085 $(EMULATOR_IMAGE) $(EMULATOR_CMD) >/dev/null
	@for i in $$(seq 60); do \
		if $(EMULATOR_READY); then echo "Emulator ready on localhost:$(EMULATOR_PORT)"; exit 0; fi; \
		sleep 0.5; \
	done; \
	docker logs --tail 20 $(EMULATOR_NAME); docker stop $(EMULATOR_NAME) >/dev/null; \
	echo "The emulator did not start"; exit 1

emulator-down: ## Stop the emulator started by `make emulator-up`
	@docker stop $(EMULATOR_NAME) >/dev/null && echo "Emulator stopped"

clean: ## Remove the venv and caches
	rm -rf $(VENV) .pytest_cache .ruff_cache build dist src/*.egg-info
