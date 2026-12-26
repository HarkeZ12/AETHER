using System.Reflection;
using Npgsql;
using Tickets.Security;

namespace Tickets.Database;

public static class SchemaMigrator
{
    private static readonly (string Username, string Password)[] SyntheticAccounts =
    [
        ("guest", "guest-pass"),
        ("traffic", "traffic-pass"),
    ];

    public static async Task EnsureInitializedAsync(NpgsqlDataSource dataSource, Action createSharedKey, CancellationToken ct = default)
    {
        var sql = LoadMigrationSql("Tickets.migrations.001_init.sql");

        await using var conn = await dataSource.OpenConnectionAsync(ct);

        // Replicas start together. On an empty database they would create the same
        // tables at once, and each its own cookie key that the other does not know.
        await using (var cmd = new NpgsqlCommand("SELECT pg_advisory_lock(4137001);", conn))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await using (var cmd = new NpgsqlCommand(sql, conn))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }

        foreach (var (username, password) in SyntheticAccounts)
        {
            var hash = PasswordHasher.Hash(password);
            const string seedSql = """
                INSERT INTO users (username, password_hash)
                VALUES (@username, @password_hash)
                ON CONFLICT (username) DO NOTHING;
                """;
            await using var cmd = new NpgsqlCommand(seedSql, conn);
            cmd.Parameters.AddWithValue("username", username);
            cmd.Parameters.AddWithValue("password_hash", hash);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        createSharedKey();
        await using (var cmd = new NpgsqlCommand("SELECT pg_advisory_unlock(4137001);", conn))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    private static string LoadMigrationSql(string resourceName)
    {
        var assembly = Assembly.GetExecutingAssembly();
        using var stream = assembly.GetManifestResourceStream(resourceName)
            ?? throw new InvalidOperationException($"Embedded migration resource '{resourceName}' was not found.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
