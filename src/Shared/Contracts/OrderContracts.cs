using System.ComponentModel.DataAnnotations;
using Shared.Entities;

namespace Shared.Contracts;

public record CreateOrderRequest(
    [property: Required, StringLength(150, MinimumLength = 1)] string CustomerName,
    [property: EmailAddress] string? CustomerEmail,
    [property: Required, MinLength(1)] List<CreateOrderItemRequest> Items
);

public record CreateOrderItemRequest(
    [property: Required, StringLength(150, MinimumLength = 1)] string ProductName,
    [property: Range(1, 10000)] int Quantity,
    [property: Range(0.01, 1000000000)] decimal UnitPrice = 100000m
);

public record OrderItemResponse(
    Guid Id,
    string ProductName,
    int Quantity,
    decimal UnitPrice,
    decimal Subtotal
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
    List<OrderItemResponse> Items
);

public record ProcessOrderMessage(
    Guid OrderId,
    string CustomerName,
    DateTime CreatedAt
);

public record OrderStatusChangedEvent(
    Guid EventId,
    Guid OrderId,
    string CustomerName,
    string PreviousStatus,
    string NewStatus,
    string? Note,
    decimal TotalAmount,
    DateTime OccurredAt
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
        )).ToList()
    );
}
