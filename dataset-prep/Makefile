.PHONY: test lint first-real

# The probe (E2a.8) is a separate uv project with its own gate; this folder's gate runs both.
test:
	uv run pytest -q
	$(MAKE) -C probe test

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy
	$(MAKE) -C probe lint

# The first real dataset (E2a.10): make first-real STEP=dry-run|download|convert|check|instruments|all
# Scope: datasets/first-real.txt. Paths and parallelism can be overridden:
#   make first-real STEP=convert JOBS=8 RAW=../../data/raw/binance DATASETS=../../data/datasets
STEP ?=
JOBS ?= 4
LIST ?= datasets/first-real.txt
RAW ?= ../../data/raw/binance
DATASETS ?= ../../data/datasets

first-real:
	@test -n "$(STEP)" || { echo "usage: make first-real STEP=dry-run|download|convert|check|instruments|all"; exit 2; }
	uv run dataset-prep first-real $(STEP) --list "$(LIST)" --raw "$(RAW)" --datasets "$(DATASETS)" --jobs $(JOBS)
