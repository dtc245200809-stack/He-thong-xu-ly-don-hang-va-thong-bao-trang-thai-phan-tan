using System.ComponentModel.DataAnnotations;
using Shared.Entities;

namespace Shared.Contracts;

public record CreateOrderRequest(
    [Required, StringLength(150, MinimumLength = 1)] string CustomerName,
    [EmailAddress] string? CustomerEmail,
    [Required, MinLength(1)] List<CreateOrderItemRequest> Items
);

public record CreateOrderItemRequest(
    [Required, StringLength(150, MinimumLength = 1)] string ProductName,
    [Range(1, 10000)] int Quantity,
    [Range(0.01, 1000000000)] decimal UnitPrice = 100000m
);

public record BatchCreateOrderRequest(
    [Required, MinLength(1), MaxLength(50)] List<CreateOrderRequest> Orders
);

public record UpdateOrderRequest(
    [Required, StringLength(150, MinimumLength = 1)] string CustomerName,
    [EmailAddress] string? CustomerEmail,
    [Required, MinLength(1)] List<CreateOrderItemRequest> Items
);

public record RegisterRequest(
    [Required, StringLength(64, MinimumLength = 3)] string Username,
    [Required, EmailAddress, StringLength(200)] string Email,
    [Required, StringLength(150, MinimumLength = 1)] string FullName,
    [Required, StringLength(100, MinimumLength = 6)] string Password
);

public record LoginRequest(
    [Required] string UsernameOrEmail,
    [Required] string Password
);

public record UserProfileResponse(
    Guid Id,
    string Username,
    string Email,
    string FullName,
    string Role,
    DateTime CreatedAt
);

public record AuthResponse(
    string Token,
    DateTime ExpiresAt,
    UserProfileResponse User
);

public record OrderItemResponse(
    Guid Id,
    string ProductName,
    int Quantity,
    decimal UnitPrice,
    decimal Subtotal
);

public record OrderStatusHistoryResponse(
    Guid Id,
    string PreviousStatus,
    string NewStatus,
    string? Note,
    string? Actor,
    DateTime OccurredAt
);

public record OrderResponse(
    Guid Id,
    string CustomerName,
    string? CustomerEmail,
    string Status,
    string? StatusNote,
    decimal TotalAmount,
    DateTime CreatedAt,
    DateTime UpdatedAt,
    List<OrderItemResponse> Items,
    string? CorrelationId = null,
    string? ProcessedByWorker = null,
    long? ProcessingDurationMs = null,
    List<OrderStatusHistoryResponse>? StatusHistory = null,
    Guid? UserId = null
)
{
    public string? FailureReason =>
        string.Equals(Status, nameof(OrderStatus.Failed), StringComparison.OrdinalIgnoreCase)
            ? StatusNote
            : null;
}

public record ProcessOrderMessage(
    Guid OrderId,
    string CustomerName,
    DateTime CreatedAt,
    string? CorrelationId = null
);

public record OrderStatusChangedEvent(
    Guid EventId,
    Guid OrderId,
    string CustomerName,
    string PreviousStatus,
    string NewStatus,
    string? Note,
    decimal TotalAmount,
    DateTime OccurredAt,
    string? CorrelationId = null,
    string? WorkerId = null,
    long? ProcessingDurationMs = null
);

public record ProductResponse(
    Guid Id,
    string Sku,
    string Name,
    decimal UnitPrice,
    int StockQuantity,
    DateTime UpdatedAt
);

public record RestockProductRequest(
    [Range(1, 100000)] int Quantity
);

public record OrderMetricsResponse(
    int TotalOrders,
    int PendingCount,
    int ProcessingCount,
    int CompletedCount,
    int FailedCount,
    int CancelledCount,
    decimal TotalCompletedRevenue,
    double AverageProcessingMs,
    double SuccessRatePercent,
    int PendingOutboxCount,
    Dictionary<string, int> OrdersByWorker
);

public record DeadLetterMessageInfo(
    string? OrderId,
    string? CustomerName,
    string? FailureReason,
    string? WorkerId,
    string? CorrelationId,
    string? FailedAt,
    string RawPayload
);

public static class OrderMappingExtensions
{
    public static OrderResponse ToResponse(this Order order) => new(
        Id: order.Id,
        CustomerName: order.CustomerName,
        CustomerEmail: order.CustomerEmail,
        Status: order.Status.ToString(),
        StatusNote: order.StatusNote,
        TotalAmount: order.TotalAmount,
        CreatedAt: order.CreatedAt,
        UpdatedAt: order.UpdatedAt,
        Items: order.Items.Select(i => new OrderItemResponse(
            Id: i.Id,
            ProductName: i.ProductName,
            Quantity: i.Quantity,
            UnitPrice: i.UnitPrice,
            Subtotal: i.Quantity * i.UnitPrice
        )).ToList(),
        CorrelationId: order.CorrelationId,
        ProcessedByWorker: order.ProcessedByWorker,
        ProcessingDurationMs: order.ProcessingDurationMs,
        StatusHistory: order.StatusHistory
            .OrderBy(h => h.OccurredAt)
            .Select(h => new OrderStatusHistoryResponse(
                Id: h.Id,
                PreviousStatus: h.PreviousStatus,
                NewStatus: h.NewStatus,
                Note: h.Note,
                Actor: h.Actor,
                OccurredAt: h.OccurredAt))
            .ToList(),
        UserId: order.UserId
    );

    public static ProductResponse ToResponse(this Product product) => new(
        Id: product.Id,
        Sku: product.Sku,
        Name: product.Name,
        UnitPrice: product.UnitPrice,
        StockQuantity: product.StockQuantity,
        UpdatedAt: product.UpdatedAt
    );

    public static UserProfileResponse ToResponse(this User user) => new(
        Id: user.Id,
        Username: user.Username,
        Email: user.Email,
        FullName: user.FullName,
        Role: user.Role,
        CreatedAt: user.CreatedAt
    );
}
