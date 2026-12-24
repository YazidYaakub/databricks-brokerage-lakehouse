# Spark 4 runs on Java 17 or 21.
JAVA_HOME ?= $(shell /usr/libexec/java_home -v 21 2>/dev/null)
export JAVA_HOME

.PHONY: test lint tiny-run

test:
	uv run pytest -q

lint:
	uv run ruff check .
	uv run ruff format --check .

# A tiny Run on this machine with made-up Market trades. No cloud account needed.
tiny-run:
	uv run python -m brokerage.run

# --- Databricks. These cost money; see README. ---

.PHONY: wheel deploy run destroy

wheel:
	uv build --wheel -q

deploy: wheel
	terraform -chdir=infra init -input=false
	terraform -chdir=infra apply

run:
	uv run --with databricks-sdk python scripts/run_job.py out/databricks.json
	uv run python -m brokerage.checker out/databricks.json

destroy:
	terraform -chdir=infra destroy
	@echo "Databricks resource groups still there (should be none):"
	@az group list --query "[?starts_with(name, 'brokerage-lakehouse')].name" -o tsv
