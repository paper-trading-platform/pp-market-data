using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace MarketData.Api.Infrastructure.InstrumentStatus;

/// <summary>
/// One `InstrumentStatusChanged` event (contracts/events/schemas/instrument-status.v1.schema.json), built from ONE read of an instrument row: the status,
/// its version and the time of the change that produced them. The `eventId` is derived from (symbol, statusVersion) under a fixed namespace, so a
/// redelivery of the same row state carries the same id (E17.4 D3) and a consumer can tell it is a repeat.
/// </summary>
public sealed record StatusEvent(string Symbol, string Status, long StatusVersion, DateTimeOffset ChangedAt)
{
    public const string Type = "InstrumentStatusChanged";

    // A fixed namespace for the name-based id. Never change it: the ids of events already on the topic would stop matching a redelivery.
    private static readonly byte[] Namespace = Encoding.UTF8.GetBytes("pp-trade/market-data-api/instrument-status/v1");

    /// <summary>A name-based UUID (SHA-256 of the namespace and "symbol|version", first 16 bytes, version nibble 8 and RFC 4122 variant bits).</summary>
    public Guid EventId
    {
        get
        {
            var name = Encoding.UTF8.GetBytes(string.Create(CultureInfo.InvariantCulture, $"{Symbol}|{StatusVersion}"));
            Span<byte> hash = stackalloc byte[32];
            SHA256.HashData([.. Namespace, 0, .. name], hash);
            Span<byte> bytes = hash[..16];
            bytes[6] = (byte)((bytes[6] & 0x0F) | 0x80);
            bytes[8] = (byte)((bytes[8] & 0x3F) | 0x80);
            return new Guid(bytes, bigEndian: true);
        }
    }

    /// <summary>UTC, ISO-8601, microseconds: the precision Postgres keeps, so the same row always gives the same text.</summary>
    public static string FormatTime(DateTimeOffset time) =>
        time.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture);

    public string ToJson()
    {
        var changedAt = FormatTime(ChangedAt);
        return JsonSerializer.Serialize(new
        {
            eventId = EventId.ToString(),
            type = Type,
            version = 1,
            occurredAt = changedAt,
            payload = new { symbol = Symbol, status = Status, statusVersion = StatusVersion, changedAt },
        });
    }
}

/// <summary>The side of the relay that talks to the broker. It returns when the broker has confirmed the message, and throws for anything else.</summary>
public interface IInstrumentStatusPublisher
{
    Task PublishAsync(StatusEvent message, CancellationToken ct);

    /// <summary>True once the client has hit an error it cannot recover from (a fatal Kafka error): every later send fails, so the service must build a
    /// new one (E17.4 review M1).</summary>
    bool IsBroken => false;
}

/// <summary>The publisher cannot send any more (a fatal client error). It leaves the relay loop so the service disposes it and builds a new one.</summary>
public sealed class StatusPublisherBrokenException(string cause) : Exception($"the status publisher is broken ({cause})");

/// <summary>Makes the publisher for a bootstrap address. A seam for tests; the service uses <see cref="KafkaStatusPublisherFactory"/>.</summary>
public interface IStatusPublisherFactory
{
    IInstrumentStatusPublisher Create(string bootstrapServers);
}
