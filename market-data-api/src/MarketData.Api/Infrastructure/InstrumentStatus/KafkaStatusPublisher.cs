using System.Text;
using Confluent.Kafka;

namespace MarketData.Api.Infrastructure.InstrumentStatus;

/// <summary>
/// The Kafka side of the relay (E17.4), the way the ledger's is: `acks=all`, an idempotent producer, and a message timeout so that a broker that does
/// not answer is a failure and not a hang. One message at a time; the call returns after the broker's delivery report, and anything but "persisted"
/// is an exception. The topic is `instrument-status`, the key is the symbol, the value is the event JSON. Nothing of the message reaches a log.
/// </summary>
public sealed class KafkaStatusPublisher(IProducer<string, string> producer, KafkaStatusPublisher.FatalFlag? fatal = null) : IInstrumentStatusPublisher, IDisposable
{
    /// <summary>Set by the client's error handler when librdkafka reports a fatal error (with an idempotent producer, every later send then fails).</summary>
    public sealed class FatalFlag
    {
        private volatile bool _set;
        public bool IsSet => _set;
        public void Set() => _set = true;
    }

    public bool IsBroken => fatal?.IsSet == true;

    public const string Topic = "instrument-status";

    public static ProducerConfig BuildConfig(string bootstrapServers) => new()
    {
        BootstrapServers = bootstrapServers,
        Acks = Acks.All,
        EnableIdempotence = true,
        MessageTimeoutMs = 10_000,
        SocketTimeoutMs = 10_000,
        LingerMs = 0,
        AllowAutoCreateTopics = false, // the kafka-init job creates the compacted topic (E17.1a, E0.24)
        ClientId = "market-data-api-status-relay",
    };

    /// <summary>
    /// librdkafka writes its own log lines to stderr, and they hold broker addresses. They are taken over here: only the severity and the facility
    /// (and, for an error, its code) reach our logger, never the text.
    /// </summary>
    public static KafkaStatusPublisher Create(string bootstrapServers, ILogger logger)
    {
        var fatal = new FatalFlag();
        return new(new ProducerBuilder<string, string>(BuildConfig(bootstrapServers))
            .SetLogHandler((_, message) => logger.Log(message.Level <= SyslogLevel.Error ? LogLevel.Error : message.Level <= SyslogLevel.Warning ? LogLevel.Warning : LogLevel.Debug, "kafka client {Facility}", message.Facility))
            .SetErrorHandler((_, error) =>
            {
                if (error.IsFatal) fatal.Set();
                logger.LogWarning("kafka client error {Code} (fatal: {Fatal})", error.Code, error.IsFatal);
            })
            .Build(), fatal);
    }

    public async Task PublishAsync(StatusEvent message, CancellationToken ct)
    {
        var kafkaMessage = new Message<string, string>
        {
            Key = message.Symbol,
            Value = message.ToJson(),
            Headers = [new Header("event-id", Encoding.UTF8.GetBytes(message.EventId.ToString()))],
        };
        var result = await producer.ProduceAsync(Topic, kafkaMessage, ct);
        if (result.Status != PersistenceStatus.Persisted) throw new KafkaNotPersistedException();
    }

    public void Dispose()
    {
        producer.Flush(TimeSpan.FromSeconds(5));
        producer.Dispose();
    }
}

public sealed class KafkaStatusPublisherFactory(ILoggerFactory loggers) : IStatusPublisherFactory
{
    public IInstrumentStatusPublisher Create(string bootstrapServers) => KafkaStatusPublisher.Create(bootstrapServers, loggers.CreateLogger("InstrumentStatusRelay"));
}

/// <summary>The broker did not confirm that the message was written. No address or payload in the message.</summary>
public sealed class KafkaNotPersistedException() : Exception("the broker did not confirm the message");
