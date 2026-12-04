using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Shared.Contracts;

namespace NotificationService.Services;

public sealed record ApiResult(
    bool Success,
    int StatusCode,
    string? ErrorMessage
);

public sealed record ApiResult<T>(
    bool Success,
    int StatusCode,
    string? ErrorMessage,
    T? Data
);

public sealed record PagedOrdersResult(
    List<OrderResponse> Orders,
    int TotalCount,
    int TotalPages,
    int Page,
    int PageSize
);

public sealed record CreateOrderOutcome(
    OrderResponse Order,
    bool IsIdempotentReplay,
    string? CorrelationId
);

public sealed record OrderApiHealthStatus(
    bool IsHealthy,
    string Status,
    string Database,
    DateTime? Timestamp
);

/// <summary>
/// Typed HTTP gateway for calling OrderApi endpoints from Blazor Server components.
/// </summary>
public sealed class OrderApiGateway
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        PropertyNameCaseInsensitive = true
    };

    private readonly IHttpClientFactory _httpClientFactory;
    private readonly DashboardSessionState _session;
    private readonly ILogger<OrderApiGateway> _logger;

    public OrderApiGateway(
        IHttpClientFactory httpClientFactory,
        DashboardSessionState session,
        ILogger<OrderApiGateway> logger)
    {
        _httpClientFactory = httpClientFactory;
        _session = session;
        _logger = logger;
    }

    // ---- Auth ----

    public Task<ApiResult<AuthResponse>> LoginAsync(
        LoginRequest request,
        CancellationToken cancellationToken = default)
        => SendJsonAsync<AuthResponse>(HttpMethod.Post, "/auth/login", request, includeAuth: false, cancellationToken: cancellationToken);

    public Task<ApiResult<AuthResponse>> RegisterAsync(
        RegisterRequest request,
        CancellationToken cancellationToken = default)
        => SendJsonAsync<AuthResponse>(HttpMethod.Post, "/auth/register", request, includeAuth: false, cancellationToken: cancellationToken);

    public Task<ApiResult<UserProfileResponse>> GetCurrentUserAsync(CancellationToken cancellationToken = default)
        => SendJsonAsync<UserProfileResponse>(HttpMethod.Get, "/auth/me", body: null, includeAuth: true, cancellationToken: cancellationToken);

    // ---- Orders ----

    public async Task<ApiResult<PagedOrdersResult>> GetOrdersAsync(
        string? status = null,
        string? customer = null,
        int page = 1,
        int pageSize = 10,
        string? sort = "newest",
        CancellationToken cancellationToken = default)
    {
        var safePage = Math.Max(1, page);
        var safePageSize = Math.Clamp(pageSize, 1, 100);

        var queryParts = new List<string>
        {
            $"page={safePage}",
            $"pageSize={safePageSize}"
        };

        if (!string.IsNullOrWhiteSpace(sort))
        {
            queryParts.Add($"sort={Uri.EscapeDataString(sort.Trim())}");
        }

        if (!string.IsNullOrWhiteSpace(status))
        {
            queryParts.Add($"status={Uri.EscapeDataString(status.Trim())}");
        }

        if (!string.IsNullOrWhiteSpace(customer))
        {
            queryParts.Add($"customer={Uri.EscapeDataString(customer.Trim())}");
        }

        var path = $"/orders?{string.Join('&', queryParts)}";

        return await ExecuteAsync(
            HttpMethod.Get,
            path,
            body: null,
            includeAuth: true,
            extraHeaders: null,
            async (response, rawBody) =>
            {
                var orders = Deserialize<List<OrderResponse>>(rawBody) ?? [];
                var totalCount = TryGetIntHeader(response, "X-Total-Count") ?? orders.Count;
                var totalPages = Math.Max(1, TryGetIntHeader(response, "X-Total-Pages") ?? 1);
                var actualPage = Math.Max(1, TryGetIntHeader(response, "X-Page") ?? safePage);
                var actualPageSize = Math.Clamp(TryGetIntHeader(response, "X-Page-Size") ?? safePageSize, 1, 100);

                return new PagedOrdersResult(orders, totalCount, totalPages, actualPage, actualPageSize);
            },
            cancellationToken);
    }

    public Task<ApiResult<OrderResponse>> GetOrderByIdAsync(Guid id, CancellationToken cancellationToken = default)
        => SendJsonAsync<OrderResponse>(HttpMethod.Get, $"/orders/{id}", body: null, includeAuth: true, cancellationToken: cancellationToken);

    public Task<ApiResult<CreateOrderOutcome>> CreateOrderAsync(
        CreateOrderRequest request,
        string? idempotencyKey = null,
        string? correlationId = null,
        CancellationToken cancellationToken = default)
    {
        Dictionary<string, string>? headers = null;
        if (!string.IsNullOrWhiteSpace(idempotencyKey) || !string.IsNullOrWhiteSpace(correlationId))
        {
            headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            if (!string.IsNullOrWhiteSpace(idempotencyKey))
            {
                headers["Idempotency-Key"] = idempotencyKey.Trim();
            }
            if (!string.IsNullOrWhiteSpace(correlationId))
            {
                headers["X-Correlation-ID"] = correlationId.Trim();
            }
        }

        return ExecuteAsync(
            HttpMethod.Post,
            "/orders",
            body: request,
            includeAuth: true,
            extraHeaders: headers,
            (response, rawBody) =>
            {
                var order = Deserialize<OrderResponse>(rawBody)
                    ?? throw new InvalidOperationException("OrderApi returned an empty OrderResponse payload.");

                var isReplay = string.Equals(
                    TryGetHeader(response, "X-Idempotent-Replay"),
                    "true",
                    StringComparison.OrdinalIgnoreCase);

                var respCorrelationId = TryGetHeader(response, "X-Correlation-ID") ?? order.CorrelationId;
                return Task.FromResult(new CreateOrderOutcome(order, isReplay, respCorrelationId));
            },
            cancellationToken);
    }

    public Task<ApiResult<List<OrderResponse>>> CreateBatchOrdersAsync(
        BatchCreateOrderRequest request,
        CancellationToken cancellationToken = default)
        => SendJsonAsync<List<OrderResponse>>(HttpMethod.Post, "/orders/batch", request, includeAuth: true, cancellationToken: cancellationToken);

    public Task<ApiResult<OrderResponse>> UpdateOrderAsync(
        Guid id,
        UpdateOrderRequest request,
        CancellationToken cancellationToken = default)
        => SendJsonAsync<OrderResponse>(HttpMethod.Put, $"/orders/{id}", request, includeAuth: true, cancellationToken: cancellationToken);

    public async Task<ApiResult> DeleteOrderAsync(Guid id, CancellationToken cancellationToken = default)
    {
        var result = await ExecuteAsync<object?>(
            HttpMethod.Delete,
            $"/orders/{id}",
            body: null,
            includeAuth: true,
            extraHeaders: null,
            (_, _) => Task.FromResult<object?>(null),
            cancellationToken);

        return new ApiResult(result.Success, result.StatusCode, result.ErrorMessage);
    }

    public Task<ApiResult<OrderResponse>> CancelOrderAsync(Guid id, CancellationToken cancellationToken = default)
        => SendJsonAsync<OrderResponse>(HttpMethod.Post, $"/orders/{id}/cancel", body: null, includeAuth: true, cancellationToken: cancellationToken);

    public Task<ApiResult<OrderResponse>> RetryOrderAsync(Guid id, CancellationToken cancellationToken = default)
        => SendJsonAsync<OrderResponse>(HttpMethod.Post, $"/orders/{id}/retry", body: null, includeAuth: true, cancellationToken: cancellationToken);

    public Task<ApiResult<OrderMetricsResponse>> GetMetricsAsync(CancellationToken cancellationToken = default)
        => SendJsonAsync<OrderMetricsResponse>(HttpMethod.Get, "/orders/metrics", body: null, includeAuth: true, cancellationToken: cancellationToken);

    // ---- Products ----

    public Task<ApiResult<List<ProductResponse>>> GetProductsAsync(CancellationToken cancellationToken = default)
        => SendJsonAsync<List<ProductResponse>>(HttpMethod.Get, "/products", body: null, includeAuth: false, cancellationToken: cancellationToken);

    public Task<ApiResult<ProductResponse>> RestockProductAsync(
        Guid id,
        int quantity,
        CancellationToken cancellationToken = default)
        => SendJsonAsync<ProductResponse>(
            HttpMethod.Post,
            $"/products/{id}/restock",
            new RestockProductRequest(quantity),
            includeAuth: true,
            cancellationToken: cancellationToken);

    // ---- DLQ ----

    public Task<ApiResult<List<DeadLetterMessageInfo>>> GetDlqAsync(
        int maxCount = 20,
        CancellationToken cancellationToken = default)
        => SendJsonAsync<List<DeadLetterMessageInfo>>(
            HttpMethod.Get,
            $"/dlq?maxCount={Math.Clamp(maxCount, 1, 100)}",
            body: null,
            includeAuth: true,
            cancellationToken: cancellationToken);

    public Task<ApiResult<string>> SimulatePoisonAsync(CancellationToken cancellationToken = default)
        => ExecuteAsync(
            HttpMethod.Post,
            "/dlq/simulate",
            body: null,
            includeAuth: true,
            extraHeaders: null,
            (_, rawBody) => Task.FromResult(TryReadJsonStringProperty(rawBody, "message")
                ?? "Poison test message queued; worker will route it to DLQ."),
            cancellationToken);

    public Task<ApiResult<int>> ReplayDlqAsync(CancellationToken cancellationToken = default)
        => ExecuteAsync(
            HttpMethod.Post,
            "/dlq/replay",
            body: null,
            includeAuth: true,
            extraHeaders: null,
            (_, rawBody) => Task.FromResult(TryReadJsonIntProperty(rawBody, "replayed") ?? 0),
            cancellationToken);

    // ---- Health ----

    public async Task<ApiResult<OrderApiHealthStatus>> CheckOrderApiHealthAsync(CancellationToken cancellationToken = default)
    {
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(TimeSpan.FromSeconds(5));

        try
        {
            using var request = CreateRequest(HttpMethod.Get, "/health", body: null, includeAuth: false, extraHeaders: null);
            var client = CreateHttpClient();
            using var response = await client.SendAsync(request, timeoutCts.Token);
            var rawBody = await response.Content.ReadAsStringAsync(timeoutCts.Token);

            var statusText = TryReadJsonStringProperty(rawBody, "status") ?? (response.IsSuccessStatusCode ? "Healthy" : "Degraded");
            var databaseText = TryReadJsonStringProperty(rawBody, "database") ?? (response.IsSuccessStatusCode ? "Connected" : "Unknown");
            DateTime? timestamp = TryReadJsonDateTimeProperty(rawBody, "timestamp");

            var health = new OrderApiHealthStatus(
                IsHealthy: response.IsSuccessStatusCode && string.Equals(statusText, "Healthy", StringComparison.OrdinalIgnoreCase),
                Status: statusText,
                Database: databaseText,
                Timestamp: timestamp);

            if (response.IsSuccessStatusCode)
            {
                return new ApiResult<OrderApiHealthStatus>(true, (int)response.StatusCode, null, health);
            }

            var err = ParseErrorMessage(rawBody, (int)response.StatusCode, response.ReasonPhrase);
            return new ApiResult<OrderApiHealthStatus>(false, (int)response.StatusCode, err, health);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            return new ApiResult<OrderApiHealthStatus>(
                Success: false,
                StatusCode: 0,
                ErrorMessage: ex.Message,
                Data: new OrderApiHealthStatus(false, "Unreachable", "Disconnected", null));
        }
    }

    // ---- Core HTTP Helpers ----

    private Task<ApiResult<T>> SendJsonAsync<T>(
        HttpMethod method,
        string relativePath,
        object? body,
        bool includeAuth,
        CancellationToken cancellationToken)
        => ExecuteAsync(
            method,
            relativePath,
            body,
            includeAuth,
            extraHeaders: null,
            (_, rawBody) =>
            {
                var parsed = Deserialize<T>(rawBody);
                return Task.FromResult(parsed!);
            },
            cancellationToken);

    private async Task<ApiResult<T>> ExecuteAsync<T>(
        HttpMethod method,
        string relativePath,
        object? body,
        bool includeAuth,
        IReadOnlyDictionary<string, string>? extraHeaders,
        Func<HttpResponseMessage, string, Task<T>> onSuccess,
        CancellationToken cancellationToken)
    {
        try
        {
            using var request = CreateRequest(method, relativePath, body, includeAuth, extraHeaders);
            var client = CreateHttpClient();
            using var response = await client.SendAsync(request, cancellationToken);
            var rawBody = await response.Content.ReadAsStringAsync(cancellationToken);

            if (!response.IsSuccessStatusCode)
            {
                var errorMessage = ParseErrorMessage(rawBody, (int)response.StatusCode, response.ReasonPhrase);
                return new ApiResult<T>(false, (int)response.StatusCode, errorMessage, default);
            }

            var data = await onSuccess(response, rawBody);
            return new ApiResult<T>(true, (int)response.StatusCode, null, data);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "OrderApi request failed: {Method} {Path}", method.Method, relativePath);
            return new ApiResult<T>(false, 0, ex.Message, default);
        }
    }

    private HttpClient CreateHttpClient()
    {
        var client = _httpClientFactory.CreateClient("OrderApi");
        client.Timeout = TimeSpan.FromSeconds(30);
        return client;
    }

    private HttpRequestMessage CreateRequest(
        HttpMethod method,
        string relativePath,
        object? body,
        bool includeAuth,
        IReadOnlyDictionary<string, string>? extraHeaders)
    {
        var baseUrl = string.IsNullOrWhiteSpace(_session.ApiBaseUrl)
            ? _session.DefaultApiBaseUrl
            : _session.ApiBaseUrl.Trim().TrimEnd('/');

        var requestUri = $"{baseUrl}{relativePath}";
        var request = new HttpRequestMessage(method, requestUri);

        if (includeAuth && !string.IsNullOrWhiteSpace(_session.Token))
        {
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", _session.Token);
        }

        if (extraHeaders is not null)
        {
            foreach (var (key, value) in extraHeaders)
            {
                request.Headers.TryAddWithoutValidation(key, value);
            }
        }

        if (body is not null)
        {
            var json = JsonSerializer.Serialize(body, JsonOptions);
            request.Content = new StringContent(json, Encoding.UTF8, "application/json");
        }

        return request;
    }

    private static T? Deserialize<T>(string rawBody)
    {
        if (string.IsNullOrWhiteSpace(rawBody))
        {
            return default;
        }

        return JsonSerializer.Deserialize<T>(rawBody, JsonOptions);
    }

    private static string ParseErrorMessage(string rawBody, int statusCode, string? reasonPhrase)
    {
        if (!string.IsNullOrWhiteSpace(rawBody))
        {
            try
            {
                using var doc = JsonDocument.Parse(rawBody);
                var root = doc.RootElement;
                if (root.ValueKind == JsonValueKind.Object)
                {
                    if (root.TryGetProperty("errors", out var errorsElement) &&
                        errorsElement.ValueKind == JsonValueKind.Object)
                    {
                        var messages = new List<string>();
                        foreach (var prop in errorsElement.EnumerateObject())
                        {
                            if (prop.Value.ValueKind == JsonValueKind.Array)
                            {
                                foreach (var item in prop.Value.EnumerateArray())
                                {
                                    var text = item.GetString();
                                    if (!string.IsNullOrWhiteSpace(text))
                                    {
                                        messages.Add(string.IsNullOrWhiteSpace(prop.Name) ? text : $"{prop.Name}: {text}");
                                    }
                                }
                            }
                            else if (prop.Value.ValueKind == JsonValueKind.String)
                            {
                                var text = prop.Value.GetString();
                                if (!string.IsNullOrWhiteSpace(text))
                                {
                                    messages.Add(string.IsNullOrWhiteSpace(prop.Name) ? text : $"{prop.Name}: {text}");
                                }
                            }
                        }

                        if (messages.Count > 0)
                        {
                            return string.Join(" | ", messages);
                        }
                    }

                    foreach (var key in new[] { "message", "detail", "title" })
                    {
                        if (root.TryGetProperty(key, out var prop) && prop.ValueKind == JsonValueKind.String)
                        {
                            var val = prop.GetString();
                            if (!string.IsNullOrWhiteSpace(val))
                            {
                                return val;
                            }
                        }
                    }
                }
            }
            catch (JsonException)
            {
                // Fall back to raw text below
            }

            var trimmed = rawBody.Trim();
            return trimmed.Length > 400 ? trimmed[..400] : trimmed;
        }

        return string.IsNullOrWhiteSpace(reasonPhrase)
            ? $"HTTP {statusCode}"
            : $"HTTP {statusCode} ({reasonPhrase})";
    }

    private static string? TryGetHeader(HttpResponseMessage response, string headerName)
        => response.Headers.TryGetValues(headerName, out var values) ? values.FirstOrDefault() : null;

    private static int? TryGetIntHeader(HttpResponseMessage response, string headerName)
        => int.TryParse(TryGetHeader(response, headerName), out var parsed) ? parsed : null;

    private static string? TryReadJsonStringProperty(string rawBody, string propertyName)
    {
        if (string.IsNullOrWhiteSpace(rawBody))
        {
            return null;
        }

        try
        {
            using var doc = JsonDocument.Parse(rawBody);
            if (doc.RootElement.ValueKind == JsonValueKind.Object &&
                doc.RootElement.TryGetProperty(propertyName, out var prop) &&
                prop.ValueKind == JsonValueKind.String)
            {
                return prop.GetString();
            }
        }
        catch (JsonException)
        {
            // Ignore non-JSON body
        }

        return null;
    }

    private static int? TryReadJsonIntProperty(string rawBody, string propertyName)
    {
        if (string.IsNullOrWhiteSpace(rawBody))
        {
            return null;
        }

        try
        {
            using var doc = JsonDocument.Parse(rawBody);
            if (doc.RootElement.ValueKind == JsonValueKind.Object &&
                doc.RootElement.TryGetProperty(propertyName, out var prop) &&
                prop.TryGetInt32(out var val))
            {
                return val;
            }
        }
        catch (JsonException)
        {
            // Ignore non-JSON body
        }

        return null;
    }

    private static DateTime? TryReadJsonDateTimeProperty(string rawBody, string propertyName)
    {
        if (string.IsNullOrWhiteSpace(rawBody))
        {
            return null;
        }

        try
        {
            using var doc = JsonDocument.Parse(rawBody);
            if (doc.RootElement.ValueKind == JsonValueKind.Object &&
                doc.RootElement.TryGetProperty(propertyName, out var prop) &&
                prop.ValueKind == JsonValueKind.String &&
                DateTime.TryParse(prop.GetString(), out var parsed))
            {
                return parsed;
            }
        }
        catch (JsonException)
        {
            // Ignore non-JSON body
        }

        return null;
    }
}
