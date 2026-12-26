using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Tickets.Endpoints;
using Xunit;

namespace Tickets.Tests;

[Collection("Postgres")]
public sealed class TicketApiTests : IClassFixture<TicketAppFactory>
{
    private readonly TicketAppFactory _factory;

    public TicketApiTests(TicketAppFactory factory)
    {
        _factory = factory;
    }

    [Fact]
    public async Task Readyz_Returns200_WhenDatabaseIsReachable()
    {
        using var client = _factory.CreateHttpsClient();
        var response = await client.GetAsync("/readyz");

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.True(response.Headers.Contains("X-Request-ID"));
        var body = await response.Content.ReadFromJsonAsync<ReadyResponse>();
        Assert.NotNull(body);
        Assert.True(body.Ready);
    }

    [Fact]
    public async Task UnauthenticatedRequests_ReturnJson401_WithoutRedirect()
    {
        using var client = _factory.CreateHttpsClient();

        var meResp = await client.GetAsync("/api/me");
        Assert.Equal(HttpStatusCode.Unauthorized, meResp.StatusCode);
        Assert.Equal("application/json", meResp.Content.Headers.ContentType?.MediaType);
        var meErr = await meResp.Content.ReadFromJsonAsync<ErrorResponse>();
        Assert.NotNull(meErr);
        Assert.Equal("UNAUTHORIZED", meErr.Code);

        var listResp = await client.GetAsync("/api/tickets");
        Assert.Equal(HttpStatusCode.Unauthorized, listResp.StatusCode);
    }

    [Fact]
    public async Task SessionFixture_LoginMeLogoutMe_MatchesContract()
    {
        await _factory.ResetTablesAsync();
        using var client = _factory.CreateHttpsClient();

        var badLogin = await client.PostAsJsonAsync("/api/login", new LoginRequest("guest", "wrong-pass"));
        Assert.Equal(HttpStatusCode.Unauthorized, badLogin.StatusCode);

        var cookie = await LoginAsync(client, "guest", "guest-pass");

        using (var meReq = AuthedRequest(HttpMethod.Get, "/api/me", cookie))
        {
            var meResp = await client.SendAsync(meReq);
            Assert.Equal(HttpStatusCode.OK, meResp.StatusCode);
            var me = await meResp.Content.ReadFromJsonAsync<MeResponse>();
            Assert.Equal("guest", me?.Username);
        }

        using (var logoutReq = AuthedRequest(HttpMethod.Post, "/api/logout", cookie))
        {
            var logoutResp = await client.SendAsync(logoutReq);
            Assert.Equal(HttpStatusCode.NoContent, logoutResp.StatusCode);
            Assert.True(logoutResp.Headers.TryGetValues("Set-Cookie", out var setCookies));
            var expiredCookie = Assert.Single(setCookies, c => c.StartsWith("tickets_auth=", StringComparison.Ordinal));
            Assert.Contains("path=/demo/", expiredCookie, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("secure", expiredCookie, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("httponly", expiredCookie, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("samesite=strict", expiredCookie, StringComparison.OrdinalIgnoreCase);
        }

        using (var meAfter = new HttpRequestMessage(HttpMethod.Get, "/api/me"))
        {
            var meResp = await client.SendAsync(meAfter);
            Assert.Equal(HttpStatusCode.Unauthorized, meResp.StatusCode);
        }
    }

    [Fact]
    public async Task TicketRetryFixture_SameKeyReplays_DifferentPayloadReturns409_SingleRowPersisted()
    {
        await _factory.ResetTablesAsync();
        using var client = _factory.CreateHttpsClient();
        var cookie = await LoginAsync(client, "guest", "guest-pass");

        var fixturePath = FindFixturePath("ticket.json");
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(fixturePath));
        var idempotencyKey = doc.RootElement.GetProperty("idempotencyKey").GetString()!;
        var title = doc.RootElement.GetProperty("body").GetProperty("title").GetString()!;
        var expectedRows = doc.RootElement.GetProperty("expectedRows").GetInt32();

        var rawBody = JsonSerializer.Serialize(new CreateTicketRequest(title));

        // First attempt commits to the database (simulating client timeout after commit)
        TicketDto firstTicket;
        using (var req1 = AuthedJsonRequest(HttpMethod.Post, "/api/tickets", cookie, rawBody, idempotencyKey, "req1"))
        {
            var resp1 = await client.SendAsync(req1);
            Assert.Equal(HttpStatusCode.Created, resp1.StatusCode);
            Assert.Equal("req1", Assert.Single(resp1.Headers.GetValues("X-Request-ID")));
            firstTicket = (await resp1.Content.ReadFromJsonAsync<TicketDto>())!;
            Assert.Equal(title, firstTicket.Title);
            Assert.Equal("open", firstTicket.Status);
        }

        // Second attempt retries with the exact same key and body
        using (var req2 = AuthedJsonRequest(HttpMethod.Post, "/api/tickets", cookie, rawBody, idempotencyKey, "req2"))
        {
            var resp2 = await client.SendAsync(req2);
            Assert.Equal(HttpStatusCode.Created, resp2.StatusCode);
            Assert.Equal("req2", Assert.Single(resp2.Headers.GetValues("X-Request-ID")));
            var secondTicket = (await resp2.Content.ReadFromJsonAsync<TicketDto>())!;
            Assert.Equal(firstTicket.Id, secondTicket.Id);
            Assert.Equal(firstTicket.Title, secondTicket.Title);
            Assert.Equal(firstTicket.Status, secondTicket.Status);
        }

        // Reusing the same key with a different body must return 409
        var changedBody = JsonSerializer.Serialize(new CreateTicketRequest("Different title"));
        using (var req3 = AuthedJsonRequest(HttpMethod.Post, "/api/tickets", cookie, changedBody, idempotencyKey, "req3"))
        {
            var resp3 = await client.SendAsync(req3);
            Assert.Equal(HttpStatusCode.Conflict, resp3.StatusCode);
            var err = await resp3.Content.ReadFromJsonAsync<ErrorResponse>();
            Assert.Equal("IDEMPOTENCY_CONFLICT", err?.Code);
        }

        Assert.Equal(expectedRows, await _factory.CountTicketsAsync());
    }

    [Fact]
    public async Task PatchScopeFixture_KeyIsScopedToConcreteTicketPath()
    {
        await _factory.ResetTablesAsync();
        using var client = _factory.CreateHttpsClient();
        var cookie = await LoginAsync(client, "guest", "guest-pass");

        var t1 = await CreateTicketAsync(client, cookie, "First ticket", "create-1");
        var t2 = await CreateTicketAsync(client, cookie, "Second ticket", "create-2");

        const string patchKey = "op-2";

        // 1. PATCH t1 -> closed (200)
        using (var req1 = AuthedJsonRequest(HttpMethod.Patch, $"/api/tickets/{t1.Id}", cookie, """{"status":"closed"}""", patchKey))
        {
            var resp1 = await client.SendAsync(req1);
            Assert.Equal(HttpStatusCode.OK, resp1.StatusCode);
            var updated = await resp1.Content.ReadFromJsonAsync<TicketDto>();
            Assert.Equal("closed", updated?.Status);
        }

        // 2. Same key on t1 with different payload -> open (409)
        using (var req2 = AuthedJsonRequest(HttpMethod.Patch, $"/api/tickets/{t1.Id}", cookie, """{"status":"open"}""", patchKey))
        {
            var resp2 = await client.SendAsync(req2);
            Assert.Equal(HttpStatusCode.Conflict, resp2.StatusCode);
        }

        // 3. Same key on t2 -> open (200, independent route scope)
        using (var req3 = AuthedJsonRequest(HttpMethod.Patch, $"/api/tickets/{t2.Id}", cookie, """{"status":"open"}""", patchKey))
        {
            var resp3 = await client.SendAsync(req3);
            Assert.Equal(HttpStatusCode.OK, resp3.StatusCode);
            var updated = await resp3.Content.ReadFromJsonAsync<TicketDto>();
            Assert.Equal("open", updated?.Status);
        }

        // 4. Replay exact same PATCH on t1 -> 200
        using (var req4 = AuthedJsonRequest(HttpMethod.Patch, $"/api/tickets/{t1.Id}", cookie, """{"status":"closed"}""", patchKey))
        {
            var resp4 = await client.SendAsync(req4);
            Assert.Equal(HttpStatusCode.OK, resp4.StatusCode);
        }
    }

    [Fact]
    public async Task ValidationAndMissingResources_ReturnExpectedErrorCodes()
    {
        await _factory.ResetTablesAsync();
        using var client = _factory.CreateHttpsClient();
        var cookie = await LoginAsync(client, "guest", "guest-pass");

        // Missing Idempotency-Key -> 400
        using (var missingKey = AuthedJsonRequest(HttpMethod.Post, "/api/tickets", cookie, """{"title":"No key"}""", idempotencyKey: null))
        {
            var resp = await client.SendAsync(missingKey);
            Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
        }

        // Unknown ticket on PATCH -> 404
        using (var notFound = AuthedJsonRequest(HttpMethod.Patch, "/api/tickets/t-missing", cookie, """{"status":"closed"}""", "op-404"))
        {
            var resp = await client.SendAsync(notFound);
            Assert.Equal(HttpStatusCode.NotFound, resp.StatusCode);
        }

        // Invalid status -> 400
        var created = await CreateTicketAsync(client, cookie, "Status check", "op-valid");
        using (var badStatus = AuthedJsonRequest(HttpMethod.Patch, $"/api/tickets/{created.Id}", cookie, """{"status":"archived"}""", "op-bad-status"))
        {
            var resp = await client.SendAsync(badStatus);
            Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
        }
    }

    [Fact]
    public async Task SharedKeyRing_CookieIssuedByReplicaOneWorksOnReplicaTwo()
    {
        await _factory.ResetTablesAsync();

        using var client1 = _factory.CreateHttpsClient();
        var cookie = await LoginAsync(client1, "guest", "guest-pass");
        var created = await CreateTicketAsync(client1, cookie, "Survives replica loss", "op-shared-1");

        // Spin up a second independent application instance pointing to the same PostgreSQL database
        await using var replicaTwo = new TicketAppFactory(_factory.ConnectionString);
        using var client2 = replicaTwo.CreateHttpsClient();

        using (var meReq = AuthedRequest(HttpMethod.Get, "/api/me", cookie))
        {
            var meResp = await client2.SendAsync(meReq);
            Assert.Equal(HttpStatusCode.OK, meResp.StatusCode);
            var me = await meResp.Content.ReadFromJsonAsync<MeResponse>();
            Assert.Equal("guest", me?.Username);
        }

        using (var listReq = AuthedRequest(HttpMethod.Get, "/api/tickets", cookie))
        {
            var listResp = await client2.SendAsync(listReq);
            Assert.Equal(HttpStatusCode.OK, listResp.StatusCode);
            var list = await listResp.Content.ReadFromJsonAsync<TicketListResponse>();
            Assert.NotNull(list);
            Assert.Contains(list.Items, t => t.Id == created.Id && t.Title == "Survives replica loss");
        }
    }

    private static async Task<string> LoginAsync(HttpClient client, string username, string password)
    {
        var loginResp = await client.PostAsJsonAsync("/api/login", new LoginRequest(username, password));
        Assert.Equal(HttpStatusCode.NoContent, loginResp.StatusCode);
        Assert.True(loginResp.Headers.TryGetValues("Set-Cookie", out var setCookies));
        var header = Assert.Single(setCookies, c => c.StartsWith("tickets_auth=", StringComparison.Ordinal));
        Assert.Contains("path=/demo/", header, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("secure", header, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("httponly", header, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("samesite=strict", header, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("domain=", header, StringComparison.OrdinalIgnoreCase);
        return header.Split(';', 2)[0];
    }

    private static async Task<TicketDto> CreateTicketAsync(HttpClient client, string cookie, string title, string key)
    {
        var raw = JsonSerializer.Serialize(new CreateTicketRequest(title));
        using var req = AuthedJsonRequest(HttpMethod.Post, "/api/tickets", cookie, raw, key);
        var resp = await client.SendAsync(req);
        Assert.Equal(HttpStatusCode.Created, resp.StatusCode);
        return (await resp.Content.ReadFromJsonAsync<TicketDto>())!;
    }

    private static HttpRequestMessage AuthedRequest(HttpMethod method, string path, string cookie)
    {
        var req = new HttpRequestMessage(method, path);
        req.Headers.Add("Cookie", cookie);
        return req;
    }

    private static HttpRequestMessage AuthedJsonRequest(
        HttpMethod method,
        string path,
        string cookie,
        string rawJson,
        string? idempotencyKey,
        string? requestId = null)
    {
        var req = AuthedRequest(method, path, cookie);
        req.Content = new StringContent(rawJson, Encoding.UTF8, "application/json");
        if (idempotencyKey is not null)
        {
            req.Headers.Add("Idempotency-Key", idempotencyKey);
        }

        if (requestId is not null)
        {
            req.Headers.Add("X-Request-ID", requestId);
        }

        return req;
    }

    private static string FindFixturePath(string fileName)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            var candidate = Path.Combine(dir.FullName, "docs", "fixtures", fileName);
            if (File.Exists(candidate))
            {
                return candidate;
            }

            dir = dir.Parent;
        }

        throw new FileNotFoundException($"Could not locate docs/fixtures/{fileName}");
    }
}
