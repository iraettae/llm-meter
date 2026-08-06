.DEFAULT_GOAL := help
.PHONY: help sync lock lint fmt typecheck test test-unit test-integration check secrets hooks clean series demo chaos reconcile-report load

UV ?= uv
GITLEAKS_VERSION ?= v8.30.1

# On macOS with Colima the docker socket lives under the home dir and testcontainers-python
# does not read the docker context, so DOCKER_HOST must be explicit. The socket override
# points Ryuk at the in-VM path, and the reconnection timeout keeps Ryuk from tearing down
# containers the moment a debugger pauses. None of this is set in CI, where ubuntu-latest
# already has docker at /var/run/docker.sock.
ifeq ($(shell uname -s),Darwin)
export DOCKER_HOST := unix://$(HOME)/.colima/default/docker.sock
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE := /var/run/docker.sock
export RYUK_RECONNECTION_TIMEOUT := 60s
endif

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

sync: ## Install the locked environment
	$(UV) sync --frozen

lock: ## Re-resolve dependencies into uv.lock
	$(UV) lock

lint: ## ruff check + format check + no em dashes in Russian docs
	$(UV) run ruff check .
	$(UV) run ruff format --check .
	$(UV) run python scripts/check_dashes.py $$(git ls-files 'docs/*.md' 'WORKLOG.md')

fmt: ## Reformat in place
	$(UV) run ruff check --fix .
	$(UV) run ruff format .

typecheck: ## mypy --strict
	$(UV) run mypy src tests scripts

test-unit: ## Tests that need no container runtime
	$(UV) run pytest -m "not integration"

test-integration: ## Tests against a real Postgres and Redis (needs a container runtime)
	$(UV) run pytest -m integration

test: ## Everything
	$(UV) run pytest

check: lint typecheck test ## What CI runs

secrets: ## gitleaks over the ENTIRE history, not just HEAD (needs a container runtime)
	docker run --rm -v "$(PWD):/repo" --entrypoint sh \
		ghcr.io/gitleaks/gitleaks:$(GITLEAKS_VERSION) \
		-c 'git config --global --add safe.directory /repo && gitleaks git /repo --redact --verbose'

hooks: ## Install the pre-commit hooks
	$(UV) run pre-commit install --install-hooks

series: ## Recompute the Prometheus series count the README publishes
	$(UV) run python scripts/count_series.py

demo: ## Bring the stack up, create a demo tenant, send traffic, show the ledger
	docker compose up -d --wait
	$(UV) run python scripts/demo.py

chaos: ## Put the fake provider into a failure mode: make chaos SCENARIO=upstream-503
	$(UV) run python scripts/chaos.py $(SCENARIO)

reconcile-report: ## The money story of a run: estimated vs reported, drift vs Redis
	$(UV) run python scripts/reconcile_report.py

load: ## Run all four load scenarios, breaker on and off; raw output to loadtest/results/
	bash loadtest/run.sh

clean: ## Drop caches
	rm -rf .pytest_cache .mypy_cache .ruff_cache .hypothesis
