using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using OrderApi.Messaging;
using Shared.Contracts;
using Shared.Data;
using Shared.Entities;

namespace OrderApi.Controllers;

[ApiController]
[Route("orders")]
public class OrdersController : ControllerBase
{
    private readonly OrderDbContext _db;
    private readonly IOrderMessagePublisher _publisher;
    private readonly ILogger<OrdersController> _logger;

    public OrdersController(
        OrderDbContext db,
        IOrderMessagePublisher publisher,
        ILogger<OrdersController> logger)
    {
        _db = db;
        _publisher = publisher;
        _logger = logger;
    }

    /// <summary>
    /// Tạo đơn hàng mới, lưu trạng thái Pending và đẩy yêu cầu xử lý vào RabbitMQ.
    /// </summary>
    [HttpPost]
    [ProducesResponseType(typeof(OrderResponse), StatusCodes.Status201Created)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    public async Task<ActionResult<OrderResponse>> CreateOrder(
        [FromBody] CreateOrderRequest request,
        CancellationToken cancellationToken)
    {
        var now = DateTime.UtcNow;
        var orderId = Guid.NewGuid();

        var items = request.Items.Select(i => new OrderItem
        {
            Id = Guid.NewGuid(),
            OrderId = orderId,
            ProductName = i.ProductName.Trim(),
            Quantity = i.Quantity,
            UnitPrice = i.UnitPrice
        }).ToList();

        var order = new Order
        {
            Id = orderId,
            CustomerName = request.CustomerName.Trim(),
            CustomerEmail = request.CustomerEmail?.Trim(),
            Status = OrderStatus.Pending,
            StatusNote = "Order created and waiting for worker processing.",
            TotalAmount = items.Sum(i => i.Quantity * i.UnitPrice),
            CreatedAt = now,
            UpdatedAt = now,
            Items = items
        };

        _db.Orders.Add(order);
        await _db.SaveChangesAsync(cancellationToken);

        _logger.LogInformation("Created order {OrderId} for customer {CustomerName}", order.Id, order.CustomerName);

        // Phát sự kiện trạng thái ban đầu (Pending) và đẩy message xử lý vào queue
        _publisher.PublishStatusChanged(new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            PreviousStatus: "None",
            NewStatus: OrderStatus.Pending.ToString(),
            Note: order.StatusNote,
            TotalAmount: order.TotalAmount,
            OccurredAt: now));

        _publisher.PublishOrderToProcess(new ProcessOrderMessage(
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            CreatedAt: order.CreatedAt));

        return CreatedAtAction(nameof(GetOrderById), new { id = order.Id }, order.ToResponse());
    }

    /// <summary>
    /// Tra cứu danh sách đơn hàng (có thể lọc theo status).
    /// </summary>
    [HttpGet]
    [ProducesResponseType(typeof(List<OrderResponse>), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    public async Task<ActionResult<List<OrderResponse>>> GetOrders(
        [FromQuery] string? status,
        CancellationToken cancellationToken)
    {
        var query = _db.Orders
            .AsNoTracking()
            .Include(o => o.Items)
            .AsQueryable();

        if (!string.IsNullOrWhiteSpace(status))
        {
            if (!Enum.TryParse<OrderStatus>(status, ignoreCase: true, out var parsedStatus))
            {
                return BadRequest(new
                {
                    message = $"Invalid status '{status}'. Allowed values: Pending, Processing, Completed, Failed."
                });
            }

            query = query.Where(o => o.Status == parsedStatus);
        }

        var orders = await query
            .OrderByDescending(o => o.CreatedAt)
            .ToListAsync(cancellationToken);

        return Ok(orders.Select(o => o.ToResponse()).ToList());
    }

    /// <summary>
    /// Tra cứu chi tiết và trạng thái của một đơn hàng theo Id.
    /// </summary>
    [HttpGet("{id:guid}")]
    [ProducesResponseType(typeof(OrderResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<ActionResult<OrderResponse>> GetOrderById(
        Guid id,
        CancellationToken cancellationToken)
    {
        var order = await _db.Orders
            .AsNoTracking()
            .Include(o => o.Items)
            .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

        if (order is null)
        {
            return NotFound(new { message = $"Order '{id}' not found." });
        }

        return Ok(order.ToResponse());
    }
}
