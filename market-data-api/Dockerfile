# market-data-api image (E4.1). Build context: market-data/market-data-api/
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY global.json Directory.Build.props MarketData.slnx ./
COPY src/MarketData.Api/MarketData.Api.csproj src/MarketData.Api/
# the solution also lists the test project, which is not part of the image: restore only the API
RUN dotnet restore src/MarketData.Api/MarketData.Api.csproj
COPY src/ src/
RUN dotnet publish src/MarketData.Api/MarketData.Api.csproj -c Release -o /out --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /out .
# the base image ships an unprivileged user `app` (uid 1654)
USER 1654
ENV ASPNETCORE_URLS=http://+:8080
EXPOSE 8080
# no curl in the image: the application answers its own health check
HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 CMD ["dotnet", "MarketData.Api.dll", "healthcheck"]
ENTRYPOINT ["dotnet", "MarketData.Api.dll"]
