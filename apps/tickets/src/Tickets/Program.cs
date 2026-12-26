using System.Text.Json;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.DataProtection.KeyManagement;
using Npgsql;
using Tickets.Database;
using Tickets.Endpoints;

var builder = WebApplication.CreateBuilder(args);

var portEnv = Environment.GetEnvironmentVariable("PORT");
if (int.TryParse(portEnv, out var port) && port > 0)
{
    builder.WebHost.UseUrls($"http://0.0.0.0:{port}");
}

builder.Services.AddSingleton(sp =>
{
    var config = sp.GetRequiredService<IConfiguration>();
    var connectionString = config.GetConnectionString("Tickets")
        ?? throw new InvalidOperationException("ConnectionStrings:Tickets (or ConnectionStrings__Tickets) is required.");
    return NpgsqlDataSource.Create(connectionString);
});
builder.Services.AddSingleton<PostgresXmlRepository>();

builder.Services.AddDataProtection()
    .SetApplicationName("aether-tickets");

builder.Services.AddOptions<KeyManagementOptions>()
    .Configure<PostgresXmlRepository>((options, repository) =>
    {
        options.XmlRepository = repository;
    });

builder.Services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme)
    .AddCookie(options =>
    {
        options.Cookie.Name = "tickets_auth";
        options.Cookie.Path = "/demo/";
        options.Cookie.HttpOnly = true;
        options.Cookie.SecurePolicy = CookieSecurePolicy.Always;
        options.Cookie.SameSite = SameSiteMode.Strict;
        options.Cookie.Domain = null;
        options.SlidingExpiration = true;
        options.ExpireTimeSpan = TimeSpan.FromHours(8);

        options.Events = new CookieAuthenticationEvents
        {
            OnRedirectToLogin = ctx => WriteAuthErrorAsync(ctx.Response, StatusCodes.Status401Unauthorized, "UNAUTHORIZED", "Authentication required"),
            OnRedirectToAccessDenied = ctx => WriteAuthErrorAsync(ctx.Response, StatusCodes.Status403Forbidden, "FORBIDDEN", "Access denied"),
        };
    });

builder.Services.AddAuthorization();

var app = builder.Build();

var dataSource = app.Services.GetRequiredService<NpgsqlDataSource>();
await SchemaMigrator.EnsureInitializedAsync(
    dataSource,
    () => app.Services.GetRequiredService<IDataProtectionProvider>().CreateProtector("startup").Protect("key"));

var replicaId = Environment.GetEnvironmentVariable("AETHER_REPLICA_ID");

app.Use(async (context, next) =>
{
    var requestId = context.Request.Headers["X-Request-ID"].ToString().Trim();
    if (string.IsNullOrEmpty(requestId))
    {
        requestId = Guid.NewGuid().ToString("N");
    }

    context.Response.OnStarting(() =>
    {
        if (!context.Response.Headers.ContainsKey("X-Request-ID"))
        {
            context.Response.Headers["X-Request-ID"] = requestId;
        }

        if (!string.IsNullOrEmpty(replicaId) && !context.Response.Headers.ContainsKey("X-Replica-ID"))
        {
            context.Response.Headers["X-Replica-ID"] = replicaId;
        }

        return Task.CompletedTask;
    });

    await next();
});

app.UseDefaultFiles();
app.UseStaticFiles();
app.UseAuthentication();
app.UseAuthorization();

app.MapTicketEndpoints();

app.Run();

static Task WriteAuthErrorAsync(HttpResponse response, int statusCode, string code, string message)
{
    response.StatusCode = statusCode;
    response.ContentType = "application/json; charset=utf-8";
    var payload = JsonSerializer.Serialize(new ErrorResponse(code, message, false));
    return response.WriteAsync(payload);
}

public partial class Program
{
}
