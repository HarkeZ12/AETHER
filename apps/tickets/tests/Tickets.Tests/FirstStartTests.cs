using System.Net;
using System.Net.Http.Json;
using Npgsql;
using Tickets.Endpoints;
using Xunit;

namespace Tickets.Tests;

[Collection("Postgres")]
public sealed class FirstStartTests
{
    // AETHER starts both replicas at the same moment, the first time on an empty database.
    [Fact]
    public async Task ReplicasStartingTogether_ShareOneKey()
    {
        for (var round = 0; round < 5; round++)
        {
            var name = $"first_start_{Guid.NewGuid():N}";
            var admin = new TicketAppFactory().ConnectionString;
            await ExecuteAsync(admin, $"CREATE DATABASE {name}");
            var connection = new NpgsqlConnectionStringBuilder(admin) { Database = name, Pooling = false }.ConnectionString;
            try
            {
                await using var one = new TicketAppFactory(connection);
                await using var two = new TicketAppFactory(connection);
                await Task.WhenAll(Task.Run(() => one.Services), Task.Run(() => two.Services));

                using var clientOne = one.CreateHttpsClient();
                using var clientTwo = two.CreateHttpsClient();
                foreach (var (from, to) in new[] { (clientOne, clientTwo), (clientTwo, clientOne) })
                {
                    var login = await from.PostAsJsonAsync("/api/login", new LoginRequest("guest", "guest-pass"));
                    Assert.Equal(HttpStatusCode.NoContent, login.StatusCode);
                    using var me = new HttpRequestMessage(HttpMethod.Get, "/api/me");
                    me.Headers.Add("Cookie", Assert.Single(login.Headers.GetValues("Set-Cookie")).Split(';', 2)[0]);
                    Assert.Equal(HttpStatusCode.OK, (await to.SendAsync(me)).StatusCode);
                }

                Assert.Equal(1L, await ExecuteAsync(connection, "SELECT COUNT(*) FROM data_protection_keys"));
            }
            finally
            {
                await ExecuteAsync(admin, $"DROP DATABASE {name} WITH (FORCE)");
            }
        }
    }

    private static async Task<object?> ExecuteAsync(string connectionString, string sql)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        return await cmd.ExecuteScalarAsync();
    }
}
