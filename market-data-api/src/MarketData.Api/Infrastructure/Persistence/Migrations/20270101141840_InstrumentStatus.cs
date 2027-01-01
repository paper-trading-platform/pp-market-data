using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace MarketData.Api.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class InstrumentStatus : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.AddColumn<DateTimeOffset>(
                name: "status_changed_at",
                table: "instruments",
                type: "timestamp with time zone",
                nullable: true);

            migrationBuilder.AddColumn<long>(
                name: "status_published_version",
                table: "instruments",
                type: "bigint",
                nullable: false,
                defaultValue: 0L);

            migrationBuilder.AddColumn<long>(
                name: "status_version",
                table: "instruments",
                type: "bigint",
                nullable: false,
                defaultValue: 0L);

            migrationBuilder.AddCheckConstraint(
                name: "ck_instruments_status_published",
                table: "instruments",
                sql: "status_published_version <= status_version");

            migrationBuilder.AddCheckConstraint(
                name: "ck_instruments_status_version",
                table: "instruments",
                sql: "status_version >= 0");

            // The relay's query (E17.4): only the rows whose latest change is not on the topic yet. By hand, because EF cannot keep two indexes on `symbol`.
            migrationBuilder.Sql("CREATE INDEX ix_instruments_status_unpublished ON instruments (symbol) WHERE status_published_version < status_version");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("DROP INDEX IF EXISTS ix_instruments_status_unpublished");

            migrationBuilder.DropCheckConstraint(
                name: "ck_instruments_status_published",
                table: "instruments");

            migrationBuilder.DropCheckConstraint(
                name: "ck_instruments_status_version",
                table: "instruments");

            migrationBuilder.DropColumn(
                name: "status_changed_at",
                table: "instruments");

            migrationBuilder.DropColumn(
                name: "status_published_version",
                table: "instruments");

            migrationBuilder.DropColumn(
                name: "status_version",
                table: "instruments");
        }
    }
}
