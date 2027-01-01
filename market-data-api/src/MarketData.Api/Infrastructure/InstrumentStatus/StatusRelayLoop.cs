using Npgsql;

namespace MarketData.Api.Infrastructure.InstrumentStatus;

/// <summary>
/// The relay's life (E17.4): one ACTIVE relay per database, by a session-level advisory lock held on a connection of its own (two relays would race on
/// the same rows and could publish an older version after a newer one). A relay that does not get the lock is a standby and looks again every few
/// seconds; the lock goes when its connection does, so a crashed relay's standby takes over. The active relay runs a round every poll; a failed
/// delivery just waits for the next poll (a round already waits up to the producer's timeout on a broker that does not answer), and a database
/// that cannot be reached backs off, doubling up to 30 seconds. Nothing here may take the service down: the endpoints work without the relay.
/// </summary>
public sealed class StatusRelayLoop(string connectionString, IInstrumentStatusPublisher publisher, RelayOptions options, ILogger logger)
{
    private const int LockNamespace = 17004; // E17.4
    private const int LockKey = 1;

    public async Task RunAsync(CancellationToken ct)
    {
        var outer = options.BackoffStart;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                // Pooling off: closing the connection really ends the session, so the lock goes with it.
                await using var guard = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
                await guard.OpenAsync(ct);
                if (!await TryLockAsync(guard, ct))
                {
                    await Task.Delay(options.StandbyRetry, ct);
                    continue;
                }
                logger.LogInformation("instrument status relay is active");
                outer = options.BackoffStart;
                // Reads, marks and the lock check before each send all use the lock's own connection (review M2).
                var relay = new StatusRelay(connectionString, publisher, logger, guard, c => StillHoldsLockAsync(guard, c));
                await RunActiveAsync(relay, guard, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception e) when (e is not StatusPublisherBrokenException) // a broken publisher goes up to the service, which builds a new one
            {
                logger.LogWarning("instrument status relay stopped its round ({ErrorType}); trying again", e.GetType().Name);
                try { await Task.Delay(outer, ct); } catch (OperationCanceledException) { return; }
                outer = Next(outer);
            }
        }
    }

    private async Task RunActiveAsync(StatusRelay relay, NpgsqlConnection guard, CancellationToken ct)
    {
        var lastReport = DateTime.UtcNow;
        while (!ct.IsCancellationRequested)
        {
            await StillHoldsLockAsync(guard, ct); // a dead guard connection means the lock is gone: leave, and compete again
            if (DateTime.UtcNow - lastReport > TimeSpan.FromMinutes(1))
            {
                lastReport = DateTime.UtcNow;
                await ReportLagAsync(guard, ct);
            }
            RoundResult round;
            try
            {
                round = await relay.RunOnceAsync(ct);
            }
            catch (NpgsqlException e)
            {
                logger.LogWarning("instrument status relay round failed ({ErrorType}); the rows stay unpublished", e.GetType().Name);
                await Task.Delay(options.BackoffStart, ct);
                continue;
            }
            // Nothing to send, or a failed delivery: wait for the next poll. A round that published something looks again at once.
            if (round.Published == 0 || round.Failed) await Task.Delay(options.Poll, ct);
        }
    }

    private TimeSpan Next(TimeSpan backoff) => TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, options.BackoffMax.Ticks));

    private static async Task<bool> TryLockAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT pg_try_advisory_lock(@ns, @key)", connection);
        command.Parameters.AddWithValue("ns", LockNamespace);
        command.Parameters.AddWithValue("key", LockKey);
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task StillHoldsLockAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = @ns AND objid = @key AND pid = pg_backend_pid() AND granted", connection);
        command.Parameters.AddWithValue("ns", LockNamespace);
        command.Parameters.AddWithValue("key", LockKey);
        if ((long)(await command.ExecuteScalarAsync(ct))! == 0) throw new InvalidOperationException("the relay's lock is gone");
    }

    private async Task ReportLagAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*), coalesce(extract(epoch FROM now() - min(status_changed_at)), 0)::bigint FROM instruments WHERE status_published_version < status_version", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct) && reader.GetInt64(0) > 0)
        {
            logger.LogWarning("instrument status relay: {Unpublished} changes are not on the topic yet, the oldest {Seconds} seconds old", reader.GetInt64(0), reader.GetInt64(1));
        }
    }
}
