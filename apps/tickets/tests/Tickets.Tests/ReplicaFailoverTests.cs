using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Tickets.Endpoints;
using Xunit;

namespace Tickets.Tests;

[Collection("Postgres")]
public sealed class ReplicaFailoverTests
{
    [Fact]
    public async Task SessionAndTicket_SurviveLosingServingReplica()
    {
        var replicaOne = new TicketAppFactory();
        await replicaOne.ResetTablesAsync();

        string authCookie;
        TicketDto created;

        // 1. User signs in and creates a ticket on replica 1
        using (var client1 = replicaOne.CreateHttpsClient())
        {
            var loginResp = await client1.PostAsJsonAsync("/api/login", new LoginRequest("guest", "guest-pass"));
            Assert.Equal(HttpStatusCode.NoContent, loginResp.StatusCode);
            var setCookie = Assert.Single(
                loginResp.Headers.GetValues("Set-Cookie"),
                c => c.StartsWith("tickets_auth=", StringComparison.Ordinal));
            authCookie = setCookie.Split(';', 2)[0];

            var createReq = new HttpRequestMessage(HttpMethod.Post, "/api/tickets")
            {
                Content = new StringContent("""{"title":"Failover ticket"}""", Encoding.UTF8, "application/json"),
            };
            createReq.Headers.Add("Cookie", authCookie);
            createReq.Headers.Add("Idempotency-Key", "failover-op-1");

            var createResp = await client1.SendAsync(createReq);
            Assert.Equal(HttpStatusCode.Created, createResp.StatusCode);
            created = (await createResp.Content.ReadFromJsonAsync<TicketDto>())!;
        }

        var connStr = replicaOne.ConnectionString;

        // 2. Serving replica 1 dies completely
        await replicaOne.DisposeAsync();

        // 3. Replica 2 starts cold and must honor the existing session, ticket, and idempotency key
        await using var replicaTwo = new TicketAppFactory(connStr);
        using var client2 = replicaTwo.CreateHttpsClient();

        using (var meReq = new HttpRequestMessage(HttpMethod.Get, "/api/me"))
        {
            meReq.Headers.Add("Cookie", authCookie);
            var meResp = await client2.SendAsync(meReq);
            Assert.Equal(HttpStatusCode.OK, meResp.StatusCode);
            var me = await meResp.Content.ReadFromJsonAsync<MeResponse>();
            Assert.Equal("guest", me?.Username);
        }

        using (var listReq = new HttpRequestMessage(HttpMethod.Get, "/api/tickets"))
        {
            listReq.Headers.Add("Cookie", authCookie);
            var listResp = await client2.SendAsync(listReq);
            Assert.Equal(HttpStatusCode.OK, listResp.StatusCode);
            var list = await listResp.Content.ReadFromJsonAsync<TicketListResponse>();
            Assert.NotNull(list);
            Assert.Contains(list.Items, t => t.Id == created.Id && t.Title == "Failover ticket");
        }

        // Retrying the original write on replica 2 replays the exact ticket with no duplicate row
        using (var retryReq = new HttpRequestMessage(HttpMethod.Post, "/api/tickets")
        {
            Content = new StringContent("""{"title":"Failover ticket"}""", Encoding.UTF8, "application/json"),
        })
        {
            retryReq.Headers.Add("Cookie", authCookie);
            retryReq.Headers.Add("Idempotency-Key", "failover-op-1");
            var retryResp = await client2.SendAsync(retryReq);
            Assert.Equal(HttpStatusCode.Created, retryResp.StatusCode);
            var replayed = await retryResp.Content.ReadFromJsonAsync<TicketDto>();
            Assert.Equal(created.Id, replayed?.Id);
        }

        Assert.Equal(1, await replicaTwo.CountTicketsAsync());
    }
}
