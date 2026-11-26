.PHONY: setup server worker api test lint test-unit test-integration integration-suite \
  exp-failures exp-events exp-load exp-reject exp-contention exp-sustained exp-sustained-fairness \
  exp-real-llm exp-validate report-gen report clean

# Experiment processes share the local API port and must run sequentially.
.NOTPARALLEL: report

VENV := .venv/bin/python
REQ  := requirements.txt

## Setup: create venv + install pinned deps
setup:
	python3 -m venv .venv
	.venv/bin/pip install --upgrade pip
	.venv/bin/pip install -r $(REQ)

## Start a local Temporal dev server. UI: http://localhost:8234
server:
	temporal server start-dev --db-filename /tmp/temporal-dev.db --port 7233 --http-port 8234

## Start the worker
worker:
	.venv/bin/python -m src.worker

## Start the HTTP API (default policy/limits)
api:
	.venv/bin/python -m src.api_server

test: test-unit test-integration

## Static checks: pyflakes over src, experiments, tests + PEP8 style (must exit 0)
lint:
	.venv/bin/python -m pyflakes src experiments tests
	.venv/bin/python -m autopep8 --exit-code --diff src/*.py experiments/*.py tests/*.py

test-unit:
	.venv/bin/python -m pytest tests/test_unit.py tests/test_literature.py -q

## Integration tests expect the harness (worker + API) to already be running.
## Use `make integration-suite` for an explicit boot -> run -> teardown.
test-integration:
	.venv/bin/python -m pytest tests/test_integration.py -q -v

## Boot a mock worker + API, run the full integration suite, then tear down.
## (Requires the Temporal dev server to be running: `make server`.)
integration-suite:
	.venv/bin/python -m tests.run_integration_suite

exp-failures:
	.venv/bin/python -m experiments.run_failures

exp-events:
	.venv/bin/python -m experiments.run_events

exp-load:
	.venv/bin/python -m experiments.run_load --both --seeds 1,2,3

exp-reject:
	.venv/bin/python -m experiments.run_load --reject

exp-contention:
	.venv/bin/python -m experiments.run_load --contention

## Sustained-overload scenario (continuous flow, both policies).
exp-sustained:
	.venv/bin/python -m experiments.run_load --sustained

## Imbalanced sustained-overload fairness (alice ~3x bob/carol, both policies).
exp-sustained-fairness:
	.venv/bin/python -m experiments.run_load --sustained-fairness

## Real-LLM run (SEPARATE from the simulated one-command report): requires
## LLM_API_KEY (and LLM_PROVIDER=deepseek) in .env. Not part of `make report`.
exp-real-llm:
	.venv/bin/python -m experiments.run_real_llm

## Post-run validation of all measurement artifacts (must exit 0). Run after the
## experiments; validates JSON completeness, per-group sample sizes, shares summing
## to ~1, zero concurrency/duplicate-publication/terminal-mutation violations.
## When real_llm_results.json is absent (no LLM_API_KEY), the real-LLM checks are
## explicitly skipped with a notice (never a hard failure for the missing key).
exp-validate:
	.venv/bin/python -m experiments.validate_results

## Regenerate the numeric REPORT tables from the raw measurement JSONs.
report-gen:
	.venv/bin/python -m experiments.report_gen

## Reproduce all simulated experiments and the report. Requires only the Temporal
## dev server (`make server`); does not need an
## API key. The real-LLM run is documented separately (`make exp-real-llm`, needs
## LLM_API_KEY); if its artifact is absent the validator skips only that check.
report: exp-failures exp-events exp-load exp-reject exp-contention exp-sustained exp-sustained-fairness report-gen exp-validate

clean:
	rm -rf data .pytest_cache .ruff_cache
	find src experiments tests -type d -name __pycache__ -prune -exec rm -rf {} +
