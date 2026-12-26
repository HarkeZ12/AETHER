using System.Xml.Linq;
using Microsoft.AspNetCore.DataProtection.Repositories;
using Npgsql;

namespace Tickets.Database;

public sealed class PostgresXmlRepository(NpgsqlDataSource dataSource) : IXmlRepository
{
    public IReadOnlyCollection<XElement> GetAllElements()
    {
        var elements = new List<XElement>();
        using var conn = dataSource.OpenConnection();
        using var cmd = new NpgsqlCommand("SELECT xml FROM data_protection_keys ORDER BY created_at ASC, id ASC;", conn);
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            elements.Add(XElement.Parse(reader.GetString(0)));
        }

        return elements.AsReadOnly();
    }

    public void StoreElement(XElement element, string friendlyName)
    {
        var id = element.Attribute("id")?.Value ?? Guid.NewGuid().ToString("D");
        var xml = element.ToString(SaveOptions.DisableFormatting);

        using var conn = dataSource.OpenConnection();
        const string sql = """
            INSERT INTO data_protection_keys (id, friendly_name, xml)
            VALUES (@id, @friendly_name, @xml)
            ON CONFLICT (id) DO NOTHING;
            """;
        using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("id", id);
        cmd.Parameters.AddWithValue("friendly_name", friendlyName ?? string.Empty);
        cmd.Parameters.AddWithValue("xml", xml);
        cmd.ExecuteNonQuery();
    }
}
