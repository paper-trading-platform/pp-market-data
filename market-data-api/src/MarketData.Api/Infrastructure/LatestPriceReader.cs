using System.Globalization;
using System.Text.RegularExpressions;
using StackExchange.Redis;

namespace MarketData.Api.Infrastructure;

/// <summary>One symbol's latest tick, as tick-writer published it. <see cref="Price"/> is the 8-decimal string, never a number.</summary>
public sealed record LatestPrice(string Symbol, string Price, long TsUs, long Seq)
{
    /// <summary>tsUs as RFC 3339 UTC: whole seconds without a fraction, otherwise six digits of microseconds.</summary>
    public string AsOf
    {
        get
        {
            var time = DateTime.UnixEpoch.AddTicks(TsUs * 10);
            return time.ToString(TsUs % 1_000_000 == 0 ? "yyyy-MM-dd'T'HH:mm:ss'Z'" : "yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture);
        }
    }

    /// <summary>The price as an integer at scale 8 (checked against the Price8 shape when it was read).</summary>
    public long PriceUnits => long.Parse(Price.Replace(".", "", StringComparison.Ordinal), CultureInfo.InvariantCulture);
}

/// <summary>
/// Reads the hashes price:latest:&lt;SYMBOL&gt; (price, tsUs, seq) that tick-writer keeps (contracts/read-models/README.md), read-only
/// (ADR-008). Shared by the slices that need a latest price, because a slice never calls another slice (ADR-002). A symbol with no key,
/// or a hash that is not a price, has no latest price: a partial answer, never an error. A Valkey failure throws
/// <see cref="ValkeyUnavailableException"/>.
/// </summary>
public sealed partial class LatestPriceReader(ValkeyConnection valkey)
{
    private const long MaxTsUs = 253402300799999999; // 9999-12-31T23:59:59.999999Z
    private static readonly RedisValue[] Fields = ["price", "tsUs", "seq"];

    [GeneratedRegex(@"^[0-9]{1,11}\.[0-9]{8}\z")]
    private static partial Regex Price8Pattern();

    /// <summary>One pipelined HMGET per symbol; the result has one entry per symbol, in order, null where there is no latest price.</summary>
    public async Task<LatestPrice?[]> ReadAsync(IReadOnlyList<string> symbols, CancellationToken ct)
    {
        var rows = await valkey.ReadAsync(async db =>
        {
            var batch = db.CreateBatch();
            var pending = symbols.Select(s => batch.HashGetAsync("price:latest:" + s, Fields)).ToArray();
            batch.Execute();
            return await Task.WhenAll(pending);
        }, ct);
        return rows.Select((row, i) => Parse(symbols[i], row)).ToArray();
    }

    private static LatestPrice? Parse(string symbol, RedisValue[] row)
    {
        if (row.Any(v => v.IsNull)) return null;
        var price = row[0].ToString();
        // 11 integer digits fit a long at scale 8; anything longer or malformed is not a price
        if (!Price8Pattern().IsMatch(price) || !long.TryParse(price.Replace(".", "", StringComparison.Ordinal), NumberStyles.None, CultureInfo.InvariantCulture, out _)) return null;
        if (!long.TryParse(row[1].ToString(), NumberStyles.None, CultureInfo.InvariantCulture, out var tsUs) || tsUs > MaxTsUs) return null;
        if (!long.TryParse(row[2].ToString(), NumberStyles.None, CultureInfo.InvariantCulture, out var seq) || seq < 1) return null;
        return new LatestPrice(symbol, price, tsUs, seq);
    }
}
