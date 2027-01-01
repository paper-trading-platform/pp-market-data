using Microsoft.Extensions.Configuration;
using System.Text.Json.Nodes;
using MarketData.Api.Infrastructure.InstrumentStatus;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MarketData.Tests.Admin;

/// <summary>E17.4: the relay with a fake publisher (fast): at-least-once, in order, one active relay per database, no secrets in logs.</summary>
[Collection(PostgresCollection.Name)]
public class RelayTests(PostgresFixture pg)
{
    private static SeedItem[] One(string symbol) => [new(symbol, "Test " + symbol)];

    [Fact]
    public async Task A_change_is_published_after_the_commit_and_then_marked()
    {
        var fake = new FakePublisher();
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol), fake: fake);
        Assert.Equal(200, (await a.DisableAsync(symbol)).Status);
        await a.WaitPublishedAsync(symbol);
        var e = Assert.Single(fake.Sent);
        Assert.Equal((symbol, "disabled", 1L), (e.Symbol, e.Status, e.StatusVersion));
        var row = await a.RowAsync(symbol);
        Assert.Equal(1L, row.Published);
    }

    [Fact]
    public async Task A_broker_that_is_down_when_the_change_happens_is_a_200_anyway_and_the_event_arrives_when_it_is_back()
    {
        var fake = new FakePublisher { Down = true };
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol), fake: fake);
        var r = await a.DisableAsync(symbol);
        Assert.Equal(200, r.Status);
        await Task.Delay(1000); // twenty polls with the broker down
        var row = await a.RowAsync(symbol);
        Assert.Equal(("disabled", 1L, 0L), (row.Status, row.Version, row.Published)); // not marked: it waits
        Assert.Empty(fake.Sent);

        fake.Down = false;
        await a.WaitPublishedAsync(symbol);
        var e = Assert.Single(fake.Sent);
        Assert.Equal(1L, e.StatusVersion);
        string logs;
        lock (a.Logs.Lines) logs = string.Join("\n", a.Logs.Lines);
        Assert.DoesNotContain("fake-broker", logs); // no address
        Assert.DoesNotContain("eventId", logs);     // no message value
    }

    [Fact]
    public async Task Changes_while_the_broker_is_down_publish_the_newest_state_and_versions_only_rise()
    {
        var fake = new FakePublisher { Down = true };
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol), fake: fake);
        await a.DisableAsync(symbol);
        await a.EnableAsync(symbol);
        await a.DisableAsync(symbol);
        // the relay has really tried while the broker was down, and marked nothing (review L3)
        await AdminEnv.WaitUntilAsync(() => Task.FromResult(fake.FailedAttempts >= 2));
        Assert.Equal(0L, (await a.RowAsync(symbol)).Published);
        fake.Down = false;
        await a.WaitPublishedAsync(symbol);
        var last = fake.Sent.Last();
        Assert.Equal(("disabled", 3L), (last.Status, last.StatusVersion));
        var versions = fake.Sent.Select(s => s.StatusVersion).ToArray();
        Assert.Equal(versions.OrderBy(v => v), versions);
        Assert.Equal(3L, (await a.RowAsync(symbol)).Published);
    }

    [Fact]
    public async Task Without_a_broker_address_the_relay_is_off_and_says_so_once_and_the_rows_wait_until_it_is_on()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol)); // MARKETDATA_KAFKA_BOOTSTRAP_SERVERS is not set
        Assert.Equal(200, (await a.DisableAsync(symbol)).Status);
        await Task.Delay(500);
        var row = await a.RowAsync(symbol);
        Assert.Equal((1L, 0L), (row.Version, row.Published));
        string[] off;
        lock (a.Logs.Lines) off = a.Logs.Lines.Where(l => l.Contains("MARKETDATA_KAFKA_BOOTSTRAP_SERVERS is not set", StringComparison.Ordinal)).ToArray();
        Assert.Single(off);

        // now the relay is on, against the same database: the waiting row is published
        var fake = new FakePublisher();
        using var stop = new CancellationTokenSource();
        var loop = new StatusRelayLoop(a.Env.ConnectionString, fake, Fast, NullLogger.Instance).RunAsync(stop.Token);
        await a.WaitPublishedAsync(symbol);
        Assert.Equal(1L, Assert.Single(fake.Sent).StatusVersion);
        await Stop(stop, loop);
    }

    internal static readonly RelayOptions Fast = new(TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(200), TimeSpan.FromMilliseconds(100));

    internal static async Task Stop(CancellationTokenSource stop, Task loop)
    {
        await stop.CancelAsync();
        await loop.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task Only_one_relay_is_active_per_database()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol)); // no relay of its own
        var first = new FakePublisher();
        var second = new FakePublisher();
        using var stop = new CancellationTokenSource();
        var l1 = new StatusRelayLoop(a.Env.ConnectionString, first, Fast, NullLogger.Instance).RunAsync(stop.Token);
        var l2 = new StatusRelayLoop(a.Env.ConnectionString, second, Fast, NullLogger.Instance).RunAsync(stop.Token);
        await Task.Delay(500); // both have tried for the lock
        for (var i = 0; i < 5; i++)
        {
            await a.DisableAsync(symbol);
            await a.WaitPublishedAsync(symbol);
            await a.EnableAsync(symbol);
            await a.WaitPublishedAsync(symbol);
        }
        Assert.True(first.Sent.Count == 0 || second.Sent.Count == 0, $"both relays published: {first.Sent.Count} and {second.Sent.Count}");
        Assert.True(first.Sent.Count + second.Sent.Count >= 1);
        await Stop(stop, Task.WhenAll(l1, l2));
    }

    [Fact]
    public async Task A_standby_takes_over_when_the_active_relay_stops()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol));
        var first = new FakePublisher();
        var second = new FakePublisher();
        using var stopFirst = new CancellationTokenSource();
        using var stopSecond = new CancellationTokenSource();
        var l1 = new StatusRelayLoop(a.Env.ConnectionString, first, Fast, NullLogger.Instance).RunAsync(stopFirst.Token);
        await Task.Delay(300); // the first one holds the lock
        var l2 = new StatusRelayLoop(a.Env.ConnectionString, second, Fast, NullLogger.Instance).RunAsync(stopSecond.Token);
        await Stop(stopFirst, l1);
        await a.DisableAsync(symbol);
        await a.WaitPublishedAsync(symbol);
        Assert.Single(second.Sent);
        Assert.Empty(first.Sent);
        await Stop(stopSecond, l2);
    }

    /// <summary>A publisher that waits at a gate inside the delivery, so that a test can move the row while a round is in flight.</summary>
    private sealed class GatedPublisher : IInstrumentStatusPublisher
    {
        public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly List<long> Versions = [];

        public async Task PublishAsync(StatusEvent message, CancellationToken ct)
        {
            Entered.TrySetResult();
            await Release.Task;
            lock (Versions) Versions.Add(message.StatusVersion);
        }
    }

    [Fact]
    public async Task Two_overlapping_rounds_never_move_the_published_mark_backwards()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol));
        await a.DisableAsync(symbol); // version 1
        var slow = new GatedPublisher();
        var slowRound = new StatusRelay(a.Env.ConnectionString, slow, NullLogger.Instance).RunOnceAsync(CancellationToken.None); // read version 1, waits at the gate
        await slow.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await a.EnableAsync(symbol); // version 2
        var fast = new FakePublisher();
        var fastResult = await new StatusRelay(a.Env.ConnectionString, fast, NullLogger.Instance).RunOnceAsync(CancellationToken.None); // publishes 2, marks 2
        Assert.Equal(1, fastResult.Published);
        Assert.Equal(2L, (await a.RowAsync(symbol)).Published);
        slow.Release.SetResult(); // the older round now marks version 1
        await slowRound;
        Assert.Equal(2L, (await a.RowAsync(symbol)).Published); // still 2: the mark only moves forward
    }

    [Fact]
    public async Task A_round_carries_the_rows_current_status_version_and_change_time()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol));
        await a.DisableAsync(symbol);
        await a.EnableAsync(symbol);
        var fake = new FakePublisher();
        await new StatusRelay(a.Env.ConnectionString, fake, NullLogger.Instance).RunOnceAsync(CancellationToken.None);
        var e = Assert.Single(fake.Sent);
        Assert.Equal(("active", 2L), (e.Status, e.StatusVersion));
        await using var conn = new Npgsql.NpgsqlConnection(a.Env.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = new Npgsql.NpgsqlCommand("SELECT status_changed_at FROM instruments WHERE symbol = @s", conn);
        cmd.Parameters.AddWithValue("s", symbol);
        Assert.Equal(new DateTimeOffset(DateTime.SpecifyKind((DateTime)(await cmd.ExecuteScalarAsync())!, DateTimeKind.Utc)), e.ChangedAt);
    }

    [Fact]
    public async Task The_schema_forbids_an_unpublished_mark_above_the_version_and_a_negative_version()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol));
        await using var conn = new Npgsql.NpgsqlConnection(a.Env.ConnectionString);
        await conn.OpenAsync();
        foreach (var sql in new[]
        {
            "UPDATE instruments SET status_published_version = 1 WHERE symbol = @s",
            "UPDATE instruments SET status_version = -1 WHERE symbol = @s",
        })
        {
            await using var cmd = new Npgsql.NpgsqlCommand(sql, conn);
            cmd.Parameters.AddWithValue("s", symbol);
            var e = await Assert.ThrowsAsync<Npgsql.PostgresException>(() => cmd.ExecuteNonQueryAsync());
            Assert.Equal(Npgsql.PostgresErrorCodes.CheckViolation, e.SqlState);
        }
    }

    [Fact]
    public async Task The_relays_query_can_use_a_partial_index_on_the_unpublished_rows()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol));
        await using var conn = new Npgsql.NpgsqlConnection(a.Env.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = new Npgsql.NpgsqlCommand("SELECT indexdef FROM pg_indexes WHERE tablename = 'instruments' AND indexdef ILIKE '%status_published_version < status_version%'", conn);
        var def = (string?)await cmd.ExecuteScalarAsync();
        Assert.NotNull(def);
        Assert.Contains("WHERE", def);
    }

    // Review M2: a relay whose lock session ended must not send what it read; under the loop, reads and marks use the lock's connection.
    [Fact]
    public async Task A_relay_whose_lock_connection_is_gone_sends_nothing()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol));
        await a.DisableAsync(symbol);
        await using var guard = new Npgsql.NpgsqlConnection(new Npgsql.NpgsqlConnectionStringBuilder(a.Env.ConnectionString) { Pooling = false }.ConnectionString);
        await guard.OpenAsync();
        await using (var admin = new Npgsql.NpgsqlConnection(a.Env.ConnectionString))
        {
            await admin.OpenAsync();
            await using var kill = new Npgsql.NpgsqlCommand("SELECT pg_terminate_backend(@p)", admin);
            kill.Parameters.AddWithValue("p", guard.ProcessID);
            await kill.ExecuteScalarAsync();
        }
        var fake = new FakePublisher();
        await Assert.ThrowsAnyAsync<Exception>(() => new StatusRelay(a.Env.ConnectionString, fake, NullLogger.Instance, guard, _ => Task.CompletedTask).RunOnceAsync(CancellationToken.None));
        Assert.Empty(fake.Sent);
        Assert.Equal(0L, (await a.RowAsync(symbol)).Published);
    }

    [Fact]
    public async Task The_lock_is_checked_before_every_send_and_a_lost_lock_stops_the_round()
    {
        var first = AdminEnv.UniqueSymbol();
        var second = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, [new(first, "Test " + first), new(second, "Test " + second)]);
        await a.DisableAsync(first);
        await a.DisableAsync(second);
        var fake = new FakePublisher();
        var checks = 0;
        var relay = new StatusRelay(a.Env.ConnectionString, fake, NullLogger.Instance, beforeSend: _ =>
            ++checks == 2 ? throw new InvalidOperationException("the relay's lock is gone") : Task.CompletedTask);
        await Assert.ThrowsAsync<InvalidOperationException>(() => relay.RunOnceAsync(CancellationToken.None));
        Assert.Equal(2, checks);
        Assert.Single(fake.Sent); // the second row was read but not sent
    }

    // Review M1: a fatal client error must not leave the relay failing every poll with the same broken producer.
    [Fact]
    public async Task A_fatal_kafka_error_leaves_the_round_as_broken_and_marks_nothing()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol));
        await a.DisableAsync(symbol);
        var relay = new StatusRelay(a.Env.ConnectionString, new FatalPublisher(), NullLogger.Instance);
        await Assert.ThrowsAsync<StatusPublisherBrokenException>(() => relay.RunOnceAsync(CancellationToken.None));
        Assert.Equal(0L, (await a.RowAsync(symbol)).Published);
    }

    [Fact]
    public async Task A_publisher_that_says_it_is_broken_leaves_the_loop_instead_of_retrying_for_ever()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol));
        await a.DisableAsync(symbol);
        var broken = new FakePublisher { Down = true, Broken = true };
        var loop = new StatusRelayLoop(a.Env.ConnectionString, broken, Fast, NullLogger.Instance).RunAsync(CancellationToken.None);
        await Assert.ThrowsAsync<StatusPublisherBrokenException>(() => loop.WaitAsync(TimeSpan.FromSeconds(20)));
    }

    [Fact]
    public async Task After_a_fatal_error_the_service_builds_a_new_producer_and_the_change_arrives()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol)); // its own relay is off (no broker address)
        await a.DisableAsync(symbol);
        var factory = new FatalOnceFactory();
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["MARKETDATA_DB_CONNECTION"] = a.Env.ConnectionString,
            ["MARKETDATA_KAFKA_BOOTSTRAP_SERVERS"] = "fake-broker:9092",
            ["MARKETDATA_STATUS_RELAY_POLL_MS"] = "50",
        }).Build();
        var service = new InstrumentStatusRelayService(config, factory, NullLogger<InstrumentStatusRelayService>.Instance);
        await service.StartAsync(CancellationToken.None);
        try
        {
            await a.WaitPublishedAsync(symbol);
        }
        finally
        {
            await service.StopAsync(CancellationToken.None);
        }
        Assert.True(factory.Created >= 2, $"created {factory.Created}");
        Assert.Equal(1L, Assert.Single(factory.Good.Sent).StatusVersion);
    }

    private sealed class FatalPublisher : IInstrumentStatusPublisher
    {
        public Task PublishAsync(StatusEvent message, CancellationToken ct) =>
            throw new Confluent.Kafka.KafkaException(new Confluent.Kafka.Error(Confluent.Kafka.ErrorCode.Local_Fatal, "fatal", true));
    }

    private sealed class FatalOnceFactory : IStatusPublisherFactory
    {
        private int _created;
        public int Created => Volatile.Read(ref _created);
        public FakePublisher Good { get; } = new();

        public IInstrumentStatusPublisher Create(string bootstrapServers) =>
            Interlocked.Increment(ref _created) == 1 ? new FatalPublisher() : Good;
    }
}
