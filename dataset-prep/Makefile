.PHONY: test lint

# The probe (E2a.8) is a separate uv project with its own gate; this folder's gate runs both.
test:
	uv run pytest -q
	$(MAKE) -C probe test

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy
	$(MAKE) -C probe lint
