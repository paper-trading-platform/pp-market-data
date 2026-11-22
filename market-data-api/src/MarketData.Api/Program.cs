using MarketData.Api.Features.Instruments.Search;
using MarketData.Api.Infrastructure;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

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
var app = builder.Build();

if (string.IsNullOrWhiteSpace(app.Configuration["MARKETDATA_DB_CONNECTION"]))
{
    // The name only: a connection string holds a password and is never printed.
    Console.Error.WriteLine("error: MARKETDATA_DB_CONNECTION is not set (an Npgsql connection string)");
    return 2;
}

app.MapGet("/healthz", () => Results.Ok());
app.MapSearchInstruments();

app.Run();
return 0;

// The integration tests start the real application through WebApplicationFactory<Program>.
public partial class Program;
