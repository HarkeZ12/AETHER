using System.Text.Json.Serialization;

namespace Tickets.Endpoints;

public sealed record ErrorResponse(
    [property: JsonPropertyName("code")] string Code,
    [property: JsonPropertyName("message")] string Message,
    [property: JsonPropertyName("retryable")] bool Retryable);

public sealed record ReadyResponse(
    [property: JsonPropertyName("ready")] bool Ready);

public sealed record LoginRequest(
    [property: JsonPropertyName("username")] string? Username,
    [property: JsonPropertyName("password")] string? Password);

public sealed record MeResponse(
    [property: JsonPropertyName("username")] string Username);

public sealed record TicketDto(
    [property: JsonPropertyName("id")] string Id,
    [property: JsonPropertyName("title")] string Title,
    [property: JsonPropertyName("status")] string Status);

public sealed record TicketListResponse(
    [property: JsonPropertyName("items")] IReadOnlyList<TicketDto> Items);

public sealed record CreateTicketRequest(
    [property: JsonPropertyName("title")] string? Title);

public sealed record UpdateTicketRequest(
    [property: JsonPropertyName("title")] string? Title,
    [property: JsonPropertyName("status")] string? Status);
