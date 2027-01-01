namespace MarketData.Api.Infrastructure.InstrumentStatus;

/// <summary>
/// Runs the status relay inside the service when `MARKETDATA_KAFKA_BOOTSTRAP_SERVERS` is set (E17.4). Otherwise it says once that it is off and does
/// nothing: the endpoints still work, the changes wait in the database, and they are published once the variable is set and the service restarted.
/// </summary>
public sealed class InstrumentStatusRelayService(IConfiguration configuration, IStatusPublisherFactory factory, ILogger<InstrumentStatusRelayService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var settings = RelaySettings.TryRead(configuration, out _);
        var connection = configuration["MARKETDATA_DB_CONNECTION"];
        if (settings is not { Enabled: true } || string.IsNullOrWhiteSpace(connection))
        {
            logger.LogInformation("instrument status relay is off: {Variable} is not set; status changes wait in the database until it is", RelaySettings.BootstrapVariable);
            return;
        }
        await Task.Yield(); // never delay the start of the host
        var wait = TimeSpan.FromSeconds(1);
        while (!stoppingToken.IsCancellationRequested)
        {
            try // nothing here may stop the host: the endpoints work without the relay
            {
                var publisher = factory.Create(settings.BootstrapServers!);
                try
                {
                    await new StatusRelayLoop(connection, publisher, settings.Options(), logger).RunAsync(stoppingToken);
                    return;
                }
                finally
                {
                    (publisher as IDisposable)?.Dispose();
                }
            }
            catch (Exception e) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogError("instrument status relay stopped ({ErrorType}); starting again", e.GetType().Name);
                try { await Task.Delay(wait, stoppingToken); } catch (OperationCanceledException) { return; }
                wait = TimeSpan.FromSeconds(Math.Min(wait.TotalSeconds * 2, 30));
            }
            catch (Exception) { return; } // shutting down; a failing Flush must not surface
        }
    }
}
