using MarketData.Api.Features.Bars.GetBars;
using MarketData.Api.Features.Instruments.ChangeStatus;
using MarketData.Api.Features.Instruments.GetDetail;
using MarketData.Api.Features.Instruments.Search;
using MarketData.Api.Features.Prices.GetLatest;
using MarketData.Api.Features.Watchlists;
using MarketData.Api.Infrastructure;
using MarketData.Api.Infrastructure.Auth;
using MarketData.Api.Infrastructure.InstrumentStatus;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;

// `MarketData.Api migrate` applies the database migrations, loads the instrument seed and exits.
if (args.Length > 0 && args[0] == "migrate")
{
    return await MigrateCommand.RunAsync(Environment.GetEnvironmentVariable, Console.Out, Console.Error);
}

// `MarketData.Api healthcheck` asks this container's own /healthz (the image's HEALTHCHECK); the exit code is the answer.
if (args.Length > 0 && args[0] == "healthcheck")
{
    var port = Environment.GetEnvironmentVariable("ASPNETCORE_URLS")?.Split(':').LastOrDefault()?.TrimEnd('/') ?? "8080";
    try
    {
        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(4) };
        return (await http.GetAsync($"http://127.0.0.1:{port}/healthz")).IsSuccessStatusCode ? 0 : 1;
    }
    catch (Exception e) when (e is HttpRequestException or TaskCanceledException)
    {
        return 1;
    }
}

var builder = WebApplication.CreateBuilder(args);
// The connection string is read when the first request needs it, from MARKETDATA_DB_CONNECTION (environment only).
builder.Services.AddDbContext<MarketDataDbContext>((sp, options) =>
    options.UseNpgsql(sp.GetRequiredService<IConfiguration>()["MARKETDATA_DB_CONNECTION"]));
// Bars (E4.4): the ticks database as the read-only role, and the replay clock in Valkey. Both are opened on first use.
builder.Services.AddSingleton<TicksDatabase>();
builder.Services.AddSingleton<ValkeyConnection>();
builder.Services.AddSingleton<IReplayClock, ValkeyReplayClock>();
builder.Services.AddSingleton<LatestPriceReader>();
// Watchlists (E4.5): the token check. Auth's keys come from AUTH_JWKS_URL (the compose network name by default), fetched on first use.
builder.Services.TryAddSingleton(TimeProvider.System);
builder.Services.TryAddSingleton(_ => JwksHttp.Create());
builder.Services.AddSingleton(sp =>
{
    var config = sp.GetRequiredService<IConfiguration>();
    static TimeSpan Seconds(string? value, int fallback) => TimeSpan.FromSeconds(int.TryParse(value, out var n) && n > 0 ? n : fallback);
    return new JwksKeyStore(config["AUTH_JWKS_URL"] ?? "http://auth:8080/.well-known/jwks.json", sp.GetRequiredService<JwksHttp>(), sp.GetRequiredService<TimeProvider>(),
        Seconds(config["AUTH_JWKS_CACHE_SECONDS"], 300), Seconds(config["AUTH_JWKS_MIN_REFRESH_SECONDS"], 30), TimeSpan.FromSeconds(5), sp.GetRequiredService<ILogger<JwksKeyStore>>());
});
builder.Services.AddSingleton<TokenValidator>();
builder.Services.AddSingleton<RequireUser>();
// Instrument status (E17.4): the relay publishes admin status changes to Kafka at least once; it is off without MARKETDATA_KAFKA_BOOTSTRAP_SERVERS.
builder.Services.TryAddSingleton<IStatusPublisherFactory, KafkaStatusPublisherFactory>();
builder.Services.AddHostedService<InstrumentStatusRelayService>();
var app = builder.Build();

if (string.IsNullOrWhiteSpace(app.Configuration["MARKETDATA_DB_CONNECTION"]))
{
    // The name only: a connection string holds a password and is never printed.
    Console.Error.WriteLine("error: MARKETDATA_DB_CONNECTION is not set (an Npgsql connection string)");
    return 2;
}

if (BarsConfigError(app.Configuration) is { } problem)
{
    Console.Error.WriteLine("error: " + problem);
    return 2;
}

if (RelaySettings.TryRead(app.Configuration, out var badRelayVariable) is null)
{
    // The name only, never the value.
    Console.Error.WriteLine($"error: {badRelayVariable} is not valid (digits only, 50 to 60000)");
    return 2;
}

app.MapGet("/healthz", () => Results.Ok());
app.MapSearchInstruments();
app.MapGetInstrument();
app.MapChangeInstrumentStatus();
app.MapGetBars();
app.MapGetLatestPrices();
app.MapWatchlists();

app.Run();
return 0;

// Names only, never values: a connection string holds a password.
static string? BarsConfigError(IConfiguration configuration)
{
    var ticks = configuration["MARKETDATA_TICKS_CONNECTION"];
    if (string.IsNullOrWhiteSpace(ticks)) return "MARKETDATA_TICKS_CONNECTION is not set (an Npgsql connection string for the ticks database, as the read-only role marketdata_reader)";
    try
    {
        _ = new NpgsqlConnectionStringBuilder(ticks);
    }
    catch (ArgumentException)
    {
        return "MARKETDATA_TICKS_CONNECTION is not a valid Npgsql connection string";
    }
    var valkey = configuration["VALKEY_ADDR"];
    if (string.IsNullOrWhiteSpace(valkey) || !valkey.Contains(':', StringComparison.Ordinal) || valkey.Contains(',', StringComparison.Ordinal))
    {
        return "VALKEY_ADDR is not set to one host:port (the Valkey that holds price:latest:<SYMBOL>)";
    }
    return null;
}

// The integration tests start the real application through WebApplicationFactory<Program>.
public partial class Program;
