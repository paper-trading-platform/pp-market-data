using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace MarketData.Api.Infrastructure;

public static class MarketDataDatabase
{
    /// <summary>Applies the pending migrations. Running it again on an up-to-date database changes nothing.</summary>
    public static async Task MigrateAsync(string connectionString, CancellationToken ct = default)
    {
        var options = new DbContextOptionsBuilder<MarketDataDbContext>().UseNpgsql(connectionString).Options;
        await using var db = new MarketDataDbContext(options);
        await db.Database.MigrateAsync(ct);
    }
}

/// <summary>For `dotnet ef migrations add`. The connection string is a placeholder; nothing connects at design time.</summary>
public sealed class MarketDataDbContextFactory : IDesignTimeDbContextFactory<MarketDataDbContext>
{
    public MarketDataDbContext CreateDbContext(string[] args) =>
        new(new DbContextOptionsBuilder<MarketDataDbContext>().UseNpgsql("Host=design-time-only").Options);
}
