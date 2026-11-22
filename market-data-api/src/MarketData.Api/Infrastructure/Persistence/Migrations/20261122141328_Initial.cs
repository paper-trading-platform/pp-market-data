using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace MarketData.Api.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class Initial : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.AlterDatabase()
                .Annotation("Npgsql:PostgresExtension:pg_trgm", ",,");

            migrationBuilder.CreateTable(
                name: "instruments",
                columns: table => new
                {
                    symbol = table.Column<string>(type: "text", nullable: false),
                    name = table.Column<string>(type: "text", nullable: false),
                    exchange = table.Column<string>(type: "text", nullable: false),
                    currency = table.Column<string>(type: "text", nullable: false),
                    tick_size = table.Column<long>(type: "bigint", nullable: false),
                    status = table.Column<string>(type: "text", nullable: false),
                    synthetic = table.Column<bool>(type: "boolean", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false, defaultValueSql: "now()")
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_instruments", x => x.symbol);
                    table.CheckConstraint("ck_instruments_currency", "currency = 'USD'");
                    table.CheckConstraint("ck_instruments_exchange", "btrim(exchange) <> ''");
                    table.CheckConstraint("ck_instruments_name", "btrim(name) <> ''");
                    table.CheckConstraint("ck_instruments_status", "status IN ('active','disabled')");
                    table.CheckConstraint("ck_instruments_symbol", "symbol ~ '^[A-Z0-9]{2,20}$'");
                    table.CheckConstraint("ck_instruments_tick_size", "tick_size > 0");
                });

            migrationBuilder.CreateIndex(
                name: "ix_instruments_symbol_trgm",
                table: "instruments",
                column: "symbol")
                .Annotation("Npgsql:IndexMethod", "gin")
                .Annotation("Npgsql:IndexOperators", new[] { "gin_trgm_ops" });

            // Hand-written: EF cannot express an index on an expression, or a second index on the same column.
            // Trigram index on the lower-cased name (name prefix search and typo search) and a btree for short symbol prefixes.
            migrationBuilder.Sql("CREATE INDEX ix_instruments_name_trgm ON instruments USING gin (lower(name) gin_trgm_ops);");
            migrationBuilder.Sql("CREATE INDEX ix_instruments_symbol_prefix ON instruments (symbol text_pattern_ops);");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "instruments");
        }
    }
}
