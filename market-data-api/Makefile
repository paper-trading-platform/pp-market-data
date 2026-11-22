.PHONY: test lint perf

test:
	dotnet test MarketData.slnx --filter "Category!=Perf"

perf:
	dotnet test MarketData.slnx --filter "Category=Perf" --logger "console;verbosity=detailed"

lint:
	dotnet format MarketData.slnx --verify-no-changes --exclude src/MarketData.Api/Infrastructure/Persistence/Migrations
