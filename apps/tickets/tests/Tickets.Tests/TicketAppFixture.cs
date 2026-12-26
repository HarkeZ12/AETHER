using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Npgsql;

namespace Tickets.Tests;

public sealed class TicketAppFactory : WebApplicationFactory<Program>
{
    public string ConnectionString { get; }

    public TicketAppFactory()
        : this(null)
    {
    }

    internal TicketAppFactory(string? connectionString)
    {
        ConnectionString = connectionString
            ?? Environment.GetEnvironmentVariable("TEST_TICKETS_CONNECTION_STRING")
            ?? "Host=127.0.0.1;Port=5439;Database=tickets;Username=aether;Password=aether-test";
    }

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseEnvironment("Production");
        builder.ConfigureAppConfiguration((_, config) =>
        {
            config.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:Tickets"] = ConnectionString,
            });
        });
    }

    public HttpClient CreateHttpsClient()
    {
        return CreateClient(new WebApplicationFactoryClientOptions
        {
            BaseAddress = new Uri("https://localhost"),
            AllowAutoRedirect = false,
            HandleCookies = false,
        });
    }

    public async Task ResetTablesAsync()
    {
        _ = Services;
        await using var dataSource = NpgsqlDataSource.Create(ConnectionString);
        await using var conn = await dataSource.OpenConnectionAsync();
        await using var cmd = new NpgsqlCommand("TRUNCATE TABLE idempotency_records, tickets;", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    public async Task<int> CountTicketsAsync()
    {
        await using var dataSource = NpgsqlDataSource.Create(ConnectionString);
        await using var conn = await dataSource.OpenConnectionAsync();
        await using var cmd = new NpgsqlCommand("SELECT COUNT(*) FROM tickets;", conn);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync());
    }
}
