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
