using Npgsql;

namespace MarketData.Api.Infrastructure.InstrumentStatus;

/// <summary>What one round did: how many rows were delivered and marked, and whether a delivery failed (the round stopped there).</summary>
public sealed record RoundResult(int Published, bool Failed);

/// <summary>
/// One round of the status relay (E17.4). The instruments table is the outbox: a row whose `status_published_version` is below its `status_version`
/// has a change the topic has not seen.
///  - The round reads status, version and time of each such row in ONE statement, so an event always matches one state of one row.
///  - The event is delivered first, and the row is marked afterwards: `UPDATE ... SET status_published_version = @v WHERE symbol = @s AND
///    status_published_version &lt; @v`. The mark only moves forward, so two overlapping rounds cannot set it back.
///  - A crash, or a failure, between the delivery and the mark publishes the same row again: a duplicate with the same `eventId` and version, which
///    the contract allows (at least once). Nothing is ever marked before the broker confirmed it.
///  - If the status changed again meanwhile, the row still has a newer version than the mark, and the next round publishes it; versions may skip.
///  - The round stops at the first failed delivery (a broker that does not answer is the same for every row); that row and the rest wait.
///  - A fatal client error (the publisher says it is broken, or a KafkaException marked fatal) is not a failed delivery: it leaves the loop as
///    <see cref="StatusPublisherBrokenException"/>, so the service builds a new producer instead of failing every poll for ever (review M1).
///  - Under the loop (review M2), the reads and the marks run on the connection that holds the advisory lock, and the lock is checked again before
///    every send: a relay whose session ended fails its round before it sends anything it read. A short window between that check and the send
///    remains (closing it would need fencing on the Kafka side); a newer version from the other relay is still never overwritten in the table, and a
///    consumer ignores a lower version. Without a guard (tests), each read and mark opens its own connection.
/// Logs carry the symbol, the version and an exception type, never the message or an address.
/// </summary>
public sealed class StatusRelay(string connectionString, IInstrumentStatusPublisher publisher, ILogger logger, NpgsqlConnection? guard = null, Func<CancellationToken, Task>? beforeSend = null)
{
    private const int Batch = 100;

    public async Task<RoundResult> RunOnceAsync(CancellationToken ct)
    {
        var rows = await TakeBatchAsync(ct);
        var published = 0;
        foreach (var row in rows)
        {
            ct.ThrowIfCancellationRequested(); // a stopping service sends nothing new
            if (beforeSend is not null) await beforeSend(ct); // still the active relay? (throws when the lock is gone)
            try
            {
                await publisher.PublishAsync(row, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception e) when (publisher.IsBroken || e is Confluent.Kafka.KafkaException { Error.IsFatal: true })
            {
                logger.LogError("instrument status publisher hit a fatal error ({ErrorType}) at {Symbol} (version {Version}); a new one is built", e.GetType().Name, row.Symbol, row.StatusVersion);
                throw new StatusPublisherBrokenException(e.GetType().Name);
            }
            catch (Exception e)
            {
                logger.LogWarning("instrument status of {Symbol} (version {Version}) was not delivered ({ErrorType}); it waits and is tried again", row.Symbol, row.StatusVersion, e.GetType().Name);
                return new RoundResult(published, true);
            }
            // delivered: mark it, also when the service is stopping (a short bound of its own, not the cancelled token)
            using var bound = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await MarkAsync(row, bound.Token);
            published++;
        }
        return new RoundResult(published, false);
    }

    private async Task<NpgsqlConnection?> OwnConnectionAsync(CancellationToken ct)
    {
        if (guard is not null) return null;
        var own = new NpgsqlConnection(connectionString);
        await own.OpenAsync(ct);
        return own;
    }

    private async Task<List<StatusEvent>> TakeBatchAsync(CancellationToken ct)
    {
        await using var own = await OwnConnectionAsync(ct);
        var connection = guard ?? own!;
        await using var command = new NpgsqlCommand("""
            SELECT symbol, status, status_version, coalesce(status_changed_at, updated_at)
            FROM instruments
            WHERE status_published_version < status_version
            ORDER BY symbol
            LIMIT @batch
            """, connection);
        command.Parameters.AddWithValue("batch", Batch);
        var rows = new List<StatusEvent>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct)) rows.Add(new StatusEvent(reader.GetString(0), reader.GetString(1), reader.GetInt64(2), reader.GetFieldValue<DateTimeOffset>(3)));
        return rows;
    }

    private async Task MarkAsync(StatusEvent row, CancellationToken ct)
    {
        await using var own = await OwnConnectionAsync(ct);
        var connection = guard ?? own!;
        await using var command = new NpgsqlCommand("UPDATE instruments SET status_published_version = @v WHERE symbol = @s AND status_published_version < @v", connection);
        command.Parameters.AddWithValue("v", row.StatusVersion);
        command.Parameters.AddWithValue("s", row.Symbol);
        await command.ExecuteNonQueryAsync(ct);
    }
}
