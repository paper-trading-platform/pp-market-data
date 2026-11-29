using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace MarketData.Api.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class Watchlists : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "watchlists",
                columns: table => new
                {
                    id = table.Column<Guid>(type: "uuid", nullable: false),
                    user_id = table.Column<Guid>(type: "uuid", nullable: false),
                    name = table.Column<string>(type: "text", nullable: false),
                    created_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_watchlists", x => x.id);
                    table.CheckConstraint("ck_watchlists_name", "btrim(name) <> '' AND char_length(name) <= 64");
                });

            migrationBuilder.CreateTable(
                name: "watchlist_symbols",
                columns: table => new
                {
                    watchlist_id = table.Column<Guid>(type: "uuid", nullable: false),
                    position = table.Column<int>(type: "integer", nullable: false),
                    symbol = table.Column<string>(type: "text", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_watchlist_symbols", x => new { x.watchlist_id, x.position });
                    table.CheckConstraint("ck_watchlist_symbols_position", "position >= 0 AND position < 50");
                    table.ForeignKey(
                        name: "FK_watchlist_symbols_instruments_symbol",
                        column: x => x.symbol,
                        principalTable: "instruments",
                        principalColumn: "symbol",
                        onDelete: ReferentialAction.Restrict);
                    table.ForeignKey(
                        name: "FK_watchlist_symbols_watchlists_watchlist_id",
                        column: x => x.watchlist_id,
                        principalTable: "watchlists",
                        principalColumn: "id",
                        onDelete: ReferentialAction.Cascade);
                });

            migrationBuilder.CreateIndex(
                name: "IX_watchlist_symbols_symbol",
                table: "watchlist_symbols",
                column: "symbol");

            migrationBuilder.CreateIndex(
                name: "ux_watchlist_symbols_symbol",
                table: "watchlist_symbols",
                columns: new[] { "watchlist_id", "symbol" },
                unique: true);

            migrationBuilder.CreateIndex(
                name: "ix_watchlists_user_created",
                table: "watchlists",
                columns: new[] { "user_id", "created_at" });
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "watchlist_symbols");

            migrationBuilder.DropTable(
                name: "watchlists");
        }
    }
}
