# pp-market-data: fans out to each component's own targets.
COMPONENTS := dataset-prep ingestion tick-writer market-data-api ml

.PHONY: test lint

test lint:
	@for d in $(COMPONENTS); do \
		if ! $(MAKE) --no-print-directory -C $$d $@; then \
			printf '%s\n' "$@ failed in market-data/$$d" >&2; \
			exit 1; \
		fi; \
	done
