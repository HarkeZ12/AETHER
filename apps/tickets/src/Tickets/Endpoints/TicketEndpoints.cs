using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Npgsql;
using Tickets.Security;

namespace Tickets.Endpoints;

public static class TicketEndpoints
{
    private const int MaxBodyBytes = 64 * 1024;
    private const int MaxTitleLength = 200;
    private const int MaxIdempotencyKeyLength = 128;
    private const int MaxTicketsReturned = 200;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = false,
    };

    public static void MapTicketEndpoints(this WebApplication app)
    {
        app.MapGet("/readyz", HandleReadyAsync);
        app.MapPost("/api/login", HandleLoginAsync);

        var authed = app.MapGroup("/api").RequireAuthorization();
        authed.MapGet("/me", HandleMe);
        authed.MapPost("/logout", HandleLogoutAsync);
        authed.MapGet("/tickets", HandleListTicketsAsync);
        authed.MapPost("/tickets", HandleCreateTicketAsync);
        authed.MapPatch("/tickets/{id}", HandleUpdateTicketAsync);
    }

    private static async Task<IResult> HandleReadyAsync(NpgsqlDataSource dataSource, CancellationToken ct)
    {
        try
        {
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var cmd = new NpgsqlCommand("SELECT 1;", conn);
            _ = await cmd.ExecuteScalarAsync(ct);
            return Results.Ok(new ReadyResponse(true));
        }
        catch (Exception)
        {
            return JsonError(StatusCodes.Status503ServiceUnavailable, "DB_UNAVAILABLE", "Database unavailable", true);
        }
    }

    private static async Task<IResult> HandleLoginAsync(HttpContext context, NpgsqlDataSource dataSource, CancellationToken ct)
    {
        var (rawBytes, readError) = await ReadBodyBytesAsync(context, ct);
        if (readError is not null)
        {
            return readError;
        }

        LoginRequest? body;
        try
        {
            body = JsonSerializer.Deserialize<LoginRequest>(rawBytes, JsonOptions);
        }
        catch (JsonException)
        {
            return JsonError(StatusCodes.Status400BadRequest, "INVALID_JSON", "Malformed JSON request body", false);
        }

        var username = body?.Username?.Trim();
        var password = body?.Password;
        if (string.IsNullOrEmpty(username) || string.IsNullOrEmpty(password))
        {
            return JsonError(StatusCodes.Status400BadRequest, "INVALID_INPUT", "Username and password are required", false);
        }

        string? storedHash;
        try
        {
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var cmd = new NpgsqlCommand("SELECT password_hash FROM users WHERE username = @username;", conn);
            cmd.Parameters.AddWithValue("username", username);
            storedHash = (string?)await cmd.ExecuteScalarAsync(ct);
        }
        catch (NpgsqlException)
        {
            return JsonError(StatusCodes.Status503ServiceUnavailable, "DB_UNAVAILABLE", "Database unavailable", true);
        }

        if (storedHash is null || !PasswordHasher.Verify(password, storedHash))
        {
            return JsonError(StatusCodes.Status401Unauthorized, "INVALID_CREDENTIALS", "Invalid username or password", false);
        }

        var claims = new[] { new Claim(ClaimTypes.Name, username) };
        var identity = new ClaimsIdentity(claims, CookieAuthenticationDefaults.AuthenticationScheme);
        var principal = new ClaimsPrincipal(identity);
        await context.SignInAsync(
            CookieAuthenticationDefaults.AuthenticationScheme,
            principal,
            new AuthenticationProperties { IsPersistent = true });

        return Results.NoContent();
    }

    private static IResult HandleMe(ClaimsPrincipal user)
    {
        var username = user.Identity?.Name;
        if (string.IsNullOrEmpty(username))
        {
            return JsonError(StatusCodes.Status401Unauthorized, "UNAUTHORIZED", "Authentication required", false);
        }

        return Results.Ok(new MeResponse(username));
    }

    private static async Task HandleLogoutAsync(HttpContext context)
    {
        await context.SignOutAsync(CookieAuthenticationDefaults.AuthenticationScheme);
        context.Response.StatusCode = StatusCodes.Status204NoContent;
    }

    private static async Task<IResult> HandleListTicketsAsync(ClaimsPrincipal user, NpgsqlDataSource dataSource, CancellationToken ct)
    {
        var username = user.Identity?.Name;
        if (string.IsNullOrEmpty(username))
        {
            return JsonError(StatusCodes.Status401Unauthorized, "UNAUTHORIZED", "Authentication required", false);
        }

        try
        {
            var items = new List<TicketDto>();
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            const string sql = """
                SELECT id, title, status
                FROM tickets
                WHERE owner_username = @username
                ORDER BY created_at DESC, id ASC
                LIMIT @limit;
                """;
            await using var cmd = new NpgsqlCommand(sql, conn);
            cmd.Parameters.AddWithValue("username", username);
            cmd.Parameters.AddWithValue("limit", MaxTicketsReturned);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                items.Add(new TicketDto(reader.GetString(0), reader.GetString(1), reader.GetString(2)));
            }

            return Results.Ok(new TicketListResponse(items));
        }
        catch (NpgsqlException)
        {
            return JsonError(StatusCodes.Status503ServiceUnavailable, "DB_UNAVAILABLE", "Database unavailable", true);
        }
    }

    private static async Task<IResult> HandleCreateTicketAsync(HttpContext context, ClaimsPrincipal user, NpgsqlDataSource dataSource, CancellationToken ct)
    {
        var username = user.Identity?.Name;
        if (string.IsNullOrEmpty(username))
        {
            return JsonError(StatusCodes.Status401Unauthorized, "UNAUTHORIZED", "Authentication required", false);
        }

        var idempotencyKey = context.Request.Headers["Idempotency-Key"].ToString().Trim();
        if (string.IsNullOrEmpty(idempotencyKey) || idempotencyKey.Length > MaxIdempotencyKeyLength)
        {
            return JsonError(StatusCodes.Status400BadRequest, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key header must be 1 to 128 characters", false);
        }

        var (rawBytes, readError) = await ReadBodyBytesAsync(context, ct);
        if (readError is not null)
        {
            return readError;
        }

        CreateTicketRequest? body;
        try
        {
            body = JsonSerializer.Deserialize<CreateTicketRequest>(rawBytes, JsonOptions);
        }
        catch (JsonException)
        {
            return JsonError(StatusCodes.Status400BadRequest, "INVALID_JSON", "Malformed JSON request body", false);
        }

        var title = body?.Title?.Trim();
        if (string.IsNullOrEmpty(title) || title.Length > MaxTitleLength)
        {
            return JsonError(StatusCodes.Status400BadRequest, "INVALID_INPUT", "Title must be between 1 and 200 characters", false);
        }

        var digest = ComputeSha256Hex(rawBytes);
        const string route = "POST /api/tickets";

        try
        {
            return await ExecuteIdempotentWriteAsync(
                dataSource,
                username,
                route,
                idempotencyKey,
                digest,
                async (conn, tx, token) =>
                {
                    var ticketId = $"t-{Guid.NewGuid():N}"[..14];
                    const string insertTicketSql = """
                        INSERT INTO tickets (id, owner_username, title, status)
                        VALUES (@id, @owner, @title, 'open');
                        """;
                    await using var insertCmd = new NpgsqlCommand(insertTicketSql, conn, tx);
                    insertCmd.Parameters.AddWithValue("id", ticketId);
                    insertCmd.Parameters.AddWithValue("owner", username);
                    insertCmd.Parameters.AddWithValue("title", title);
                    await insertCmd.ExecuteNonQueryAsync(token);

                    var dto = new TicketDto(ticketId, title, "open");
                    return (StatusCodes.Status201Created, JsonSerializer.Serialize(dto, JsonOptions));
                },
                ct);
        }
        catch (NpgsqlException)
        {
            return JsonError(StatusCodes.Status503ServiceUnavailable, "DB_UNAVAILABLE", "Database unavailable", true);
        }
    }

    private static async Task<IResult> HandleUpdateTicketAsync(string id, HttpContext context, ClaimsPrincipal user, NpgsqlDataSource dataSource, CancellationToken ct)
    {
        var username = user.Identity?.Name;
        if (string.IsNullOrEmpty(username))
        {
            return JsonError(StatusCodes.Status401Unauthorized, "UNAUTHORIZED", "Authentication required", false);
        }

        var idempotencyKey = context.Request.Headers["Idempotency-Key"].ToString().Trim();
        if (string.IsNullOrEmpty(idempotencyKey) || idempotencyKey.Length > MaxIdempotencyKeyLength)
        {
            return JsonError(StatusCodes.Status400BadRequest, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key header must be 1 to 128 characters", false);
        }

        var (rawBytes, readError) = await ReadBodyBytesAsync(context, ct);
        if (readError is not null)
        {
            return readError;
        }

        UpdateTicketRequest? body;
        try
        {
            body = JsonSerializer.Deserialize<UpdateTicketRequest>(rawBytes, JsonOptions);
        }
        catch (JsonException)
        {
            return JsonError(StatusCodes.Status400BadRequest, "INVALID_JSON", "Malformed JSON request body", false);
        }

        var hasTitle = body?.Title is not null;
        var hasStatus = body?.Status is not null;
        if (!hasTitle && !hasStatus)
        {
            return JsonError(StatusCodes.Status400BadRequest, "INVALID_INPUT", "At least one of title or status must be provided", false);
        }

        var trimmedTitle = body?.Title?.Trim();
        if (hasTitle && (string.IsNullOrEmpty(trimmedTitle) || trimmedTitle.Length > MaxTitleLength))
        {
            return JsonError(StatusCodes.Status400BadRequest, "INVALID_INPUT", "Title must be between 1 and 200 characters", false);
        }

        if (hasStatus && body!.Status is not ("open" or "closed"))
        {
            return JsonError(StatusCodes.Status400BadRequest, "INVALID_INPUT", "Status must be 'open' or 'closed'", false);
        }

        var digest = ComputeSha256Hex(rawBytes);
        var route = $"PATCH /api/tickets/{id}";

        try
        {
            return await ExecuteIdempotentWriteAsync(
                dataSource,
                username,
                route,
                idempotencyKey,
                digest,
                async (conn, tx, token) =>
                {
                    const string updateSql = """
                        UPDATE tickets
                        SET title = COALESCE(@title, title),
                            status = COALESCE(@status, status),
                            updated_at = NOW()
                        WHERE id = @id AND owner_username = @owner
                        RETURNING id, title, status;
                        """;
                    await using var cmd = new NpgsqlCommand(updateSql, conn, tx);
                    cmd.Parameters.AddWithValue("id", id);
                    cmd.Parameters.AddWithValue("owner", username);
                    cmd.Parameters.AddWithValue("title", (object?)trimmedTitle ?? DBNull.Value);
                    cmd.Parameters.AddWithValue("status", (object?)body?.Status ?? DBNull.Value);

                    await using var reader = await cmd.ExecuteReaderAsync(token);
                    if (!await reader.ReadAsync(token))
                    {
                        return (StatusCodes.Status404NotFound, null);
                    }

                    var dto = new TicketDto(reader.GetString(0), reader.GetString(1), reader.GetString(2));
                    return (StatusCodes.Status200OK, JsonSerializer.Serialize(dto, JsonOptions));
                },
                ct);
        }
        catch (NpgsqlException)
        {
            return JsonError(StatusCodes.Status503ServiceUnavailable, "DB_UNAVAILABLE", "Database unavailable", true);
        }
    }

    private static async Task<IResult> ExecuteIdempotentWriteAsync(
        NpgsqlDataSource dataSource,
        string username,
        string route,
        string idempotencyKey,
        string digest,
        Func<NpgsqlConnection, NpgsqlTransaction, CancellationToken, Task<(int StatusCode, string? ResponseBody)>> mutation,
        CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);

        try
        {
            await using var tx = await conn.BeginTransactionAsync(ct);

            var existing = await FindIdempotencyRecordAsync(conn, tx, username, route, idempotencyKey, ct);
            if (existing is not null)
            {
                await tx.RollbackAsync(ct);
                return ResolveExistingIdempotencyRecord(existing.Value, digest);
            }

            var (statusCode, responseBody) = await mutation(conn, tx, ct);
            if (responseBody is null)
            {
                await tx.RollbackAsync(ct);
                return JsonError(StatusCodes.Status404NotFound, "NOT_FOUND", "Ticket not found", false);
            }

            const string insertKeySql = """
                INSERT INTO idempotency_records (username, route, idempotency_key, request_sha256, status_code, response_body)
                VALUES (@username, @route, @key, @digest, @status_code, @response_body);
                """;
            await using (var keyCmd = new NpgsqlCommand(insertKeySql, conn, tx))
            {
                keyCmd.Parameters.AddWithValue("username", username);
                keyCmd.Parameters.AddWithValue("route", route);
                keyCmd.Parameters.AddWithValue("key", idempotencyKey);
                keyCmd.Parameters.AddWithValue("digest", digest);
                keyCmd.Parameters.AddWithValue("status_code", statusCode);
                keyCmd.Parameters.AddWithValue("response_body", responseBody);
                await keyCmd.ExecuteNonQueryAsync(ct);
            }

            await tx.CommitAsync(ct);
            return Results.Content(responseBody, "application/json", Encoding.UTF8, statusCode);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UniqueViolation)
        {
            var existing = await FindIdempotencyRecordAsync(conn, null, username, route, idempotencyKey, ct);
            if (existing is not null)
            {
                return ResolveExistingIdempotencyRecord(existing.Value, digest);
            }

            throw;
        }
    }

    private static async Task<(string Digest, int StatusCode, string ResponseBody)?> FindIdempotencyRecordAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string username,
        string route,
        string idempotencyKey,
        CancellationToken ct)
    {
        const string selectSql = """
            SELECT request_sha256, status_code, response_body
            FROM idempotency_records
            WHERE username = @username AND route = @route AND idempotency_key = @key;
            """;
        await using var cmd = new NpgsqlCommand(selectSql, conn, tx);
        cmd.Parameters.AddWithValue("username", username);
        cmd.Parameters.AddWithValue("route", route);
        cmd.Parameters.AddWithValue("key", idempotencyKey);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        return (reader.GetString(0), reader.GetInt32(1), reader.GetString(2));
    }

    private static IResult ResolveExistingIdempotencyRecord((string Digest, int StatusCode, string ResponseBody) existing, string digest)
    {
        if (!string.Equals(existing.Digest, digest, StringComparison.Ordinal))
        {
            return JsonError(
                StatusCodes.Status409Conflict,
                "IDEMPOTENCY_CONFLICT",
                "Idempotency key was already used with a different request payload",
                false);
        }

        return Results.Content(existing.ResponseBody, "application/json", Encoding.UTF8, existing.StatusCode);
    }

    private static async Task<(byte[] Bytes, IResult? Error)> ReadBodyBytesAsync(HttpContext context, CancellationToken ct)
    {
        using var ms = new MemoryStream();
        var buffer = new byte[4096];
        var total = 0;

        while (true)
        {
            var read = await context.Request.Body.ReadAsync(buffer, ct);
            if (read == 0)
            {
                break;
            }

            total += read;
            if (total > MaxBodyBytes)
            {
                return ([], JsonError(StatusCodes.Status400BadRequest, "PAYLOAD_TOO_LARGE", "Request body exceeds maximum allowed size", false));
            }

            ms.Write(buffer, 0, read);
        }

        return (ms.ToArray(), null);
    }

    private static string ComputeSha256Hex(byte[] bytes)
    {
        return Convert.ToHexStringLower(SHA256.HashData(bytes));
    }

    private static IResult JsonError(int statusCode, string code, string message, bool retryable)
    {
        return Results.Json(new ErrorResponse(code, message, retryable), JsonOptions, statusCode: statusCode);
    }
}
