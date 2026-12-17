PY := .venv/bin/python
RUFF := .venv/bin/ruff
SOURCES := src tests experiments
STACK := ./scripts/docker_stack.sh
DECISION ?= approve
EXPERIMENTS := exp-failures exp-events exp-load exp-reject exp-contention exp-sustained exp-sustained-fairness
DOCKER_EXPERIMENTS := $(addprefix docker-,$(EXPERIMENTS))

# Experiments share the selected port and update one set of measurement files.
.NOTPARALLEL:
.PHONY: help setup dev demo server worker api test test-unit test-integration \
  integration-suite test-dashboard test-browser lint format check clean $(EXPERIMENTS) \
  exp-real-llm exp-real-pair report-gen exp-validate report docker-config docker-build \
  docker-up docker-down docker-reset docker-logs docker-ps docker-temporal \
  docker-test docker-integration docker-exp-validate docker-report-gen \
  docker-report $(DOCKER_EXPERIMENTS)

help:
	@printf '%s\n' \
	  'make setup             Install the pinned Python dependencies' \
	  'make dev               Start a local mock workspace on port 8000' \
	  'make demo              Run a mock job and stop all services' \
	  'make check             Run lint, offline tests and artifact checks' \
	  'make server            Start persistent Temporal for tests or experiments' \
	  'make integration-suite Run isolated mock tests on a running Temporal server' \
	  'make report            Rerun all simulations on a running Temporal server' \
	  'make docker-up         Build and start the container stack' \
	  'make docker-down       Stop it and keep both data volumes'

setup:
	python3 -m venv .venv
	$(PY) -m pip install -r requirements.txt
	$(PY) -m pip check

dev:
	$(PY) -m src.dev

demo:
	$(PY) -m src.dev --demo $(DECISION)

server:
	mkdir -p data
	temporal server start-dev --ip 127.0.0.1 --port 7233 --ui-port 8233 --db-filename ./data/temporal-dev.db

worker:
	$(PY) -m src.worker

api:
	$(PY) -m src.api_server

lint:
	$(RUFF) check $(SOURCES)
	$(RUFF) format --check $(SOURCES)

format:
	$(RUFF) format $(SOURCES)
	$(RUFF) check --fix $(SOURCES)

test-unit:
	$(PY) -m pytest -q --ignore=tests/test_integration.py

test-dashboard:
	node tests/dashboard.cjs

test-browser:
	node tests/browser.cjs

test-integration: integration-suite

integration-suite:
	$(PY) -m tests.run_integration_suite

test: test-unit integration-suite
check: lint test-unit exp-validate

# These commands leave databases, reports and workflow history intact.
clean:
	rm -rf .pytest_cache .ruff_cache
	find src experiments tests -type d -name __pycache__ -prune -exec rm -rf {} +

# Local and container runs share the same experiment arguments.
exp-failures docker-exp-failures: MODULE = experiments.run_failures
exp-events docker-exp-events: MODULE = experiments.run_events
exp-load docker-exp-load: MODULE = experiments.run_load --both --seeds 1,2,3
exp-reject docker-exp-reject: MODULE = experiments.run_load --reject
exp-contention docker-exp-contention: MODULE = experiments.run_load --contention
exp-sustained docker-exp-sustained: MODULE = experiments.run_load --sustained
exp-sustained-fairness docker-exp-sustained-fairness: MODULE = experiments.run_load --sustained-fairness
report-gen docker-report-gen: MODULE = experiments.report_gen
exp-validate docker-exp-validate: MODULE = experiments.validate_results

$(EXPERIMENTS) report-gen exp-validate:
	HARNESS_FORCE_MOCK=1 $(PY) -m $(MODULE)

exp-real-llm:
	HARNESS_FORCE_MOCK=0 $(PY) -m experiments.run_real_llm

exp-real-pair:
	HARNESS_FORCE_MOCK=0 LITERATURE_REQUEST= $(PY) -m experiments.run_real_llm --case evaluation
	HARNESS_FORCE_MOCK=0 LITERATURE_REQUEST= $(PY) -m experiments.run_real_llm --case recommendation

report: $(EXPERIMENTS) report-gen exp-validate

docker-config:
	docker compose config --quiet

docker-build docker-up docker-down docker-reset docker-logs docker-ps docker-temporal:
	$(STACK) $(@:docker-%=%)

docker-test: docker-build
	$(STACK) test -q --ignore=tests/test_integration.py

docker-integration: docker-build docker-temporal
	$(STACK) exp tests.run_integration_suite

$(DOCKER_EXPERIMENTS): docker-build docker-temporal
	$(STACK) exp $(MODULE)

docker-report-gen docker-exp-validate: docker-build
	$(STACK) offline $(MODULE)

docker-report: $(DOCKER_EXPERIMENTS) docker-report-gen docker-exp-validate
