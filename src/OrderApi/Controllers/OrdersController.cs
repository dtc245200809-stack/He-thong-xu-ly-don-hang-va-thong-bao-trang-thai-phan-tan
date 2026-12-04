using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.RateLimiting;
using Microsoft.EntityFrameworkCore;
using OrderApi.Messaging;
using Shared.Contracts;
using Shared.Data;
using Shared.Entities;
using Shared.Messaging;

namespace OrderApi.Controllers;

[ApiController]
[Route("orders")]
public class OrdersController : ControllerBase
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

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
    /// Tạo đơn hàng mới, hỗ trợ Idempotency-Key, Transactional Outbox và CorrelationId.
    /// </summary>
    [HttpPost]
    [EnableRateLimiting("orders-write")]
    [ProducesResponseType(typeof(OrderResponse), StatusCodes.Status201Created)]
    [ProducesResponseType(typeof(OrderResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public async Task<ActionResult<OrderResponse>> CreateOrder(
        [FromBody] CreateOrderRequest request,
        CancellationToken cancellationToken = default)
    {
        var validationError = ValidateCreateOrderRequest(request);
        if (validationError is not null)
        {
            return BadRequest(new { message = validationError });
        }

        var correlationId = ResolveCorrelationId();
        var idempotencyKey = Request?.Headers["Idempotency-Key"].FirstOrDefault()?.Trim();
        if (string.IsNullOrWhiteSpace(idempotencyKey))
        {
            idempotencyKey = null;
        }
        else if (idempotencyKey.Length > 128)
        {
            return BadRequest(new { message = "Idempotency-Key must be at most 128 characters." });
        }

        if (idempotencyKey is not null)
        {
            var existing = await _db.Orders
                .AsNoTracking()
                .Include(o => o.Items)
                .Include(o => o.StatusHistory)
                .FirstOrDefaultAsync(o => o.IdempotencyKey == idempotencyKey, cancellationToken);

            if (existing is not null)
            {
                if (Response is not null)
                {
                    Response.Headers["X-Idempotent-Replay"] = "true";
                }
                _logger.LogInformation(
                    "Idempotent replay for key {IdempotencyKey} -> returning existing order {OrderId}",
                    idempotencyKey,
                    existing.Id);
                return Ok(existing.ToResponse());
            }
        }

        var (order, statusEvent, processMessage, outboxItems) = BuildNewOrderAggregate(request, correlationId, idempotencyKey);

        _db.Orders.Add(order);
        _db.OutboxMessages.AddRange(outboxItems);
        await _db.SaveChangesAsync(cancellationToken);

        _logger.LogInformation(
            "Created order {OrderId} for customer {CustomerName} (CorrelationId: {CorrelationId})",
            order.Id,
            order.CustomerName,
            correlationId);

        try
        {
            _publisher.PublishStatusChanged(statusEvent);
            _publisher.PublishOrderToProcess(processMessage);

            var processedAt = DateTime.UtcNow;
            foreach (var msg in outboxItems)
            {
                msg.ProcessedAt = processedAt;
            }
            await _db.SaveChangesAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to publish RabbitMQ messages for order {OrderId}", order.Id);

            var failedAt = DateTime.UtcNow;
            order.Status = OrderStatus.Failed;
            order.StatusNote = $"Failed to enqueue order for processing (RabbitMQ unavailable: {ex.Message}).";
            order.UpdatedAt = failedAt;
            _db.OrderStatusHistories.Add(new OrderStatusHistory
            {
                Id = Guid.NewGuid(),
                OrderId = order.Id,
                PreviousStatus = OrderStatus.Pending.ToString(),
                NewStatus = OrderStatus.Failed.ToString(),
                Note = order.StatusNote,
                Actor = "OrderApi",
                OccurredAt = failedAt
            });

            foreach (var msg in outboxItems)
            {
                msg.ProcessedAt = failedAt;
                msg.LastError = ex.Message.Length > 480 ? ex.Message[..480] : ex.Message;
            }

            try
            {
                await _db.SaveChangesAsync(CancellationToken.None);
            }
            catch (Exception dbEx)
            {
                _logger.LogError(dbEx, "Failed to mark order {OrderId} as Failed after RabbitMQ publish error.", order.Id);
            }

            return StatusCode(StatusCodes.Status503ServiceUnavailable, new
            {
                message = "Order was saved but message broker (RabbitMQ) is currently unavailable.",
                orderId = order.Id,
                status = order.Status.ToString(),
                failureReason = order.StatusNote
            });
        }

        return CreatedAtAction(nameof(GetOrderById), new { id = order.Id }, order.ToResponse());
    }

    /// <summary>
    /// Tạo hàng loạt đơn hàng để kiểm thử tải và mô hình Competing Consumers nhiều Worker.
    /// </summary>
    [HttpPost("batch")]
    [EnableRateLimiting("orders-write")]
    [ProducesResponseType(typeof(List<OrderResponse>), StatusCodes.Status201Created)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public async Task<ActionResult<List<OrderResponse>>> CreateBatchOrders(
        [FromBody] BatchCreateOrderRequest request,
        CancellationToken cancellationToken = default)
    {
        if (request?.Orders is null || request.Orders.Count == 0)
        {
            return BadRequest(new { message = "At least one order is required in batch." });
        }

        if (request.Orders.Count > 50)
        {
            return BadRequest(new { message = "Batch size cannot exceed 50 orders." });
        }

        foreach (var item in request.Orders)
        {
            var err = ValidateCreateOrderRequest(item);
            if (err is not null)
            {
                return BadRequest(new { message = err });
            }
        }

        var correlationId = ResolveCorrelationId();
        var aggregates = request.Orders
            .Select(req => BuildNewOrderAggregate(req, correlationId, idempotencyKey: null))
            .ToList();

        foreach (var agg in aggregates)
        {
            _db.Orders.Add(agg.Order);
            _db.OutboxMessages.AddRange(agg.OutboxItems);
        }

        await _db.SaveChangesAsync(cancellationToken);

        foreach (var agg in aggregates)
        {
            try
            {
                _publisher.PublishStatusChanged(agg.StatusEvent);
                _publisher.PublishOrderToProcess(agg.ProcessMessage);

                var processedAt = DateTime.UtcNow;
                foreach (var outbox in agg.OutboxItems)
                {
                    outbox.ProcessedAt = processedAt;
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Batch publish deferred to outbox for order {OrderId}", agg.Order.Id);
                foreach (var outbox in agg.OutboxItems)
                {
                    outbox.LastError = ex.Message.Length > 480 ? ex.Message[..480] : ex.Message;
                }
            }
        }

        await _db.SaveChangesAsync(CancellationToken.None);

        var created = aggregates.Select(a => a.Order.ToResponse()).ToList();
        return StatusCode(StatusCodes.Status201Created, created);
    }

    /// <summary>
    /// Tra cứu danh sách đơn hàng (hỗ trợ lọc theo status, customer, sắp xếp và phân trang).
    /// </summary>
    [HttpGet]
    [ProducesResponseType(typeof(List<OrderResponse>), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    public async Task<ActionResult<List<OrderResponse>>> GetOrders(
        [FromQuery] string? status = null,
        [FromQuery] string? customer = null,
        [FromQuery] int? page = null,
        [FromQuery] int? pageSize = null,
        [FromQuery] string? sort = null,
        CancellationToken cancellationToken = default)
    {
        var query = _db.Orders
            .AsNoTracking()
            .Include(o => o.Items)
            .Include(o => o.StatusHistory)
            .AsQueryable();

        if (!string.IsNullOrWhiteSpace(status))
        {
            if (!Enum.TryParse<OrderStatus>(status.Trim(), ignoreCase: true, out var parsedStatus))
            {
                return BadRequest(new
                {
                    message = $"Invalid status '{status}'. Allowed values: Pending, Processing, Completed, Failed, Cancelled."
                });
            }

            query = query.Where(o => o.Status == parsedStatus);
        }

        if (!string.IsNullOrWhiteSpace(customer))
        {
            var customerTerm = customer.Trim().ToLower();
            query = query.Where(o =>
                o.CustomerName.ToLower().Contains(customerTerm) ||
                (o.CustomerEmail != null && o.CustomerEmail.ToLower().Contains(customerTerm)) ||
                (o.CorrelationId != null && o.CorrelationId.ToLower().Contains(customerTerm)) ||
                o.Id.ToString().ToLower().Contains(customerTerm));
        }

        var totalCount = await query.CountAsync(cancellationToken);

        query = (sort?.Trim().ToLowerInvariant()) switch
        {
            "oldest" => query.OrderBy(o => o.CreatedAt),
            "amount_desc" => query.OrderByDescending(o => o.TotalAmount).ThenByDescending(o => o.CreatedAt),
            _ => query.OrderByDescending(o => o.CreatedAt)
        };

        if (page.HasValue || pageSize.HasValue)
        {
            var safePage = Math.Max(1, page ?? 1);
            var safePageSize = Math.Clamp(pageSize ?? 20, 1, 100);
            var totalPages = Math.Max(1, (int)Math.Ceiling(totalCount / (double)safePageSize));

            query = query.Skip((safePage - 1) * safePageSize).Take(safePageSize);

            if (Response is not null)
            {
                Response.Headers["X-Page"] = safePage.ToString();
                Response.Headers["X-Page-Size"] = safePageSize.ToString();
                Response.Headers["X-Total-Pages"] = totalPages.ToString();
            }
        }

        if (Response is not null)
        {
            Response.Headers["X-Total-Count"] = totalCount.ToString();
        }

        var orders = await query.ToListAsync(cancellationToken);
        return Ok(orders.Select(o => o.ToResponse()).ToList());
    }

    /// <summary>
    /// Tra cứu chi tiết, lịch sử chuyển trạng thái và thông tin worker của một đơn hàng.
    /// </summary>
    [HttpGet("{id:guid}")]
    [ProducesResponseType(typeof(OrderResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<ActionResult<OrderResponse>> GetOrderById(
        Guid id,
        CancellationToken cancellationToken = default)
    {
        var order = await _db.Orders
            .AsNoTracking()
            .Include(o => o.Items)
            .Include(o => o.StatusHistory)
            .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

        if (order is null)
        {
            return NotFound(new { message = $"Order '{id}' not found." });
        }

        return Ok(order.ToResponse());
    }

    /// <summary>
    /// Hủy đơn hàng khi vẫn đang ở trạng thái Pending.
    /// </summary>
    [HttpPost("{id:guid}/cancel")]
    [ProducesResponseType(typeof(OrderResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    [ProducesResponseType(StatusCodes.Status409Conflict)]
    public async Task<ActionResult<OrderResponse>> CancelOrder(
        Guid id,
        CancellationToken cancellationToken = default)
    {
        var order = await _db.Orders
            .Include(o => o.Items)
            .Include(o => o.StatusHistory)
            .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

        if (order is null)
        {
            return NotFound(new { message = $"Order '{id}' not found." });
        }

        if (order.Status != OrderStatus.Pending)
        {
            return Conflict(new
            {
                message = $"Only Pending orders can be cancelled. Current status is '{order.Status}'."
            });
        }

        var now = DateTime.UtcNow;
        var note = "Order cancelled by user before worker processing.";
        order.Status = OrderStatus.Cancelled;
        order.StatusNote = note;
        order.UpdatedAt = now;

        _db.OrderStatusHistories.Add(new OrderStatusHistory
        {
            Id = Guid.NewGuid(),
            OrderId = order.Id,
            PreviousStatus = OrderStatus.Pending.ToString(),
            NewStatus = OrderStatus.Cancelled.ToString(),
            Note = note,
            Actor = "OrderApi",
            OccurredAt = now
        });

        var statusEvt = new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            PreviousStatus: OrderStatus.Pending.ToString(),
            NewStatus: OrderStatus.Cancelled.ToString(),
            Note: note,
            TotalAmount: order.TotalAmount,
            OccurredAt: now,
            CorrelationId: order.CorrelationId);

        var outbox = CreateOutboxMessage(
            nameof(OrderStatusChangedEvent),
            RabbitMqTopology.OrderEventsExchange,
            RabbitMqTopology.OrderStatusChangedRoutingKey,
            statusEvt,
            order.CorrelationId,
            now);

        _db.OutboxMessages.Add(outbox);
        await _db.SaveChangesAsync(cancellationToken);

        TryDispatchOutboxImmediately(outbox, () => _publisher.PublishStatusChanged(statusEvt));
        await _db.SaveChangesAsync(CancellationToken.None);

        return Ok(order.ToResponse());
    }

    /// <summary>
    /// Gửi xử lý lại đối với đơn hàng Failed hoặc Cancelled.
    /// </summary>
    [HttpPost("{id:guid}/retry")]
    [ProducesResponseType(typeof(OrderResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    [ProducesResponseType(StatusCodes.Status409Conflict)]
    public async Task<ActionResult<OrderResponse>> RetryOrder(
        Guid id,
        CancellationToken cancellationToken = default)
    {
        var order = await _db.Orders
            .Include(o => o.Items)
            .Include(o => o.StatusHistory)
            .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

        if (order is null)
        {
            return NotFound(new { message = $"Order '{id}' not found." });
        }

        if (order.Status is not (OrderStatus.Failed or OrderStatus.Cancelled))
        {
            return Conflict(new
            {
                message = $"Only Failed or Cancelled orders can be retried. Current status is '{order.Status}'."
            });
        }

        var now = DateTime.UtcNow;
        var previousStatus = order.Status.ToString();
        var note = "Order requeued for processing.";

        order.Status = OrderStatus.Pending;
        order.StatusNote = note;
        order.ProcessedByWorker = null;
        order.ProcessingDurationMs = null;
        order.UpdatedAt = now;

        _db.OrderStatusHistories.Add(new OrderStatusHistory
        {
            Id = Guid.NewGuid(),
            OrderId = order.Id,
            PreviousStatus = previousStatus,
            NewStatus = OrderStatus.Pending.ToString(),
            Note = note,
            Actor = "OrderApi",
            OccurredAt = now
        });

        var statusEvt = new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            PreviousStatus: previousStatus,
            NewStatus: OrderStatus.Pending.ToString(),
            Note: note,
            TotalAmount: order.TotalAmount,
            OccurredAt: now,
            CorrelationId: order.CorrelationId);

        var processMsg = new ProcessOrderMessage(
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            CreatedAt: order.CreatedAt,
            CorrelationId: order.CorrelationId);

        var outboxStatus = CreateOutboxMessage(
            nameof(OrderStatusChangedEvent),
            RabbitMqTopology.OrderEventsExchange,
            RabbitMqTopology.OrderStatusChangedRoutingKey,
            statusEvt,
            order.CorrelationId,
            now);

        var outboxProcess = CreateOutboxMessage(
            nameof(ProcessOrderMessage),
            string.Empty,
            RabbitMqTopology.OrderProcessQueue,
            processMsg,
            order.CorrelationId,
            now);

        _db.OutboxMessages.AddRange(outboxStatus, outboxProcess);
        await _db.SaveChangesAsync(cancellationToken);

        TryDispatchOutboxImmediately(outboxStatus, () => _publisher.PublishStatusChanged(statusEvt));
        TryDispatchOutboxImmediately(outboxProcess, () => _publisher.PublishOrderToProcess(processMsg));
        await _db.SaveChangesAsync(CancellationToken.None);

        return Ok(order.ToResponse());
    }

    /// <summary>
    /// Thống kê hiệu năng, tỉ lệ thành công, doanh thu và phân bổ Worker theo thời gian thực.
    /// </summary>
    [HttpGet("metrics")]
    [ProducesResponseType(typeof(OrderMetricsResponse), StatusCodes.Status200OK)]
    public async Task<ActionResult<OrderMetricsResponse>> GetMetrics(CancellationToken cancellationToken = default)
    {
        var orders = await _db.Orders
            .AsNoTracking()
            .Select(o => new
            {
                o.Status,
                o.TotalAmount,
                o.ProcessingDurationMs,
                o.ProcessedByWorker
            })
            .ToListAsync(cancellationToken);

        var pendingOutbox = await _db.OutboxMessages
            .AsNoTracking()
            .CountAsync(m => m.ProcessedAt == null, cancellationToken);

        var total = orders.Count;
        var pending = orders.Count(o => o.Status == OrderStatus.Pending);
        var processing = orders.Count(o => o.Status == OrderStatus.Processing);
        var completed = orders.Count(o => o.Status == OrderStatus.Completed);
        var failed = orders.Count(o => o.Status == OrderStatus.Failed);
        var cancelled = orders.Count(o => o.Status == OrderStatus.Cancelled);

        var revenue = orders
            .Where(o => o.Status == OrderStatus.Completed)
            .Sum(o => o.TotalAmount);

        var durations = orders
            .Where(o => o.ProcessingDurationMs.HasValue)
            .Select(o => o.ProcessingDurationMs!.Value)
            .ToList();

        var avgMs = durations.Count > 0 ? Math.Round(durations.Average(), 1) : 0.0;
        var finalized = completed + failed;
        var successRate = finalized > 0 ? Math.Round((completed * 100.0) / finalized, 1) : 0.0;

        var byWorker = orders
            .Where(o => !string.IsNullOrWhiteSpace(o.ProcessedByWorker))
            .GroupBy(o => o.ProcessedByWorker!)
            .ToDictionary(g => g.Key, g => g.Count());

        return Ok(new OrderMetricsResponse(
            TotalOrders: total,
            PendingCount: pending,
            ProcessingCount: processing,
            CompletedCount: completed,
            FailedCount: failed,
            CancelledCount: cancelled,
            TotalCompletedRevenue: revenue,
            AverageProcessingMs: avgMs,
            SuccessRatePercent: successRate,
            PendingOutboxCount: pendingOutbox,
            OrdersByWorker: byWorker));
    }

    private string ResolveCorrelationId()
    {
        var incoming = Request?.Headers["X-Correlation-ID"].FirstOrDefault()?.Trim();
        var correlationId = string.IsNullOrWhiteSpace(incoming)
            ? Guid.NewGuid().ToString("N")[..12]
            : (incoming.Length > 128 ? incoming[..128] : incoming);

        if (Response is not null)
        {
            Response.Headers["X-Correlation-ID"] = correlationId;
        }

        return correlationId;
    }

    private static string? ValidateCreateOrderRequest(CreateOrderRequest? request)
    {
        if (request is null)
        {
            return "Order request body is required.";
        }

        if (string.IsNullOrWhiteSpace(request.CustomerName))
        {
            return "CustomerName is required.";
        }

        if (request.Items is null || request.Items.Count == 0)
        {
            return "At least one order item is required.";
        }

        foreach (var item in request.Items)
        {
            if (item is null || string.IsNullOrWhiteSpace(item.ProductName))
            {
                return "Every order item must have a valid ProductName.";
            }

            if (item.Quantity <= 0)
            {
                return $"Quantity for '{item.ProductName.Trim()}' must be greater than 0.";
            }

            if (item.UnitPrice <= 0)
            {
                return $"UnitPrice for '{item.ProductName.Trim()}' must be greater than 0.";
            }
        }

        return null;
    }

    private static (
        Order Order,
        OrderStatusChangedEvent StatusEvent,
        ProcessOrderMessage ProcessMessage,
        List<OutboxMessage> OutboxItems) BuildNewOrderAggregate(
        CreateOrderRequest request,
        string correlationId,
        string? idempotencyKey)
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

        var note = "Order created and waiting for worker processing.";
        var order = new Order
        {
            Id = orderId,
            CustomerName = request.CustomerName.Trim(),
            CustomerEmail = string.IsNullOrWhiteSpace(request.CustomerEmail) ? null : request.CustomerEmail.Trim(),
            Status = OrderStatus.Pending,
            StatusNote = note,
            TotalAmount = items.Sum(i => i.Quantity * i.UnitPrice),
            IdempotencyKey = idempotencyKey,
            CorrelationId = correlationId,
            CreatedAt = now,
            UpdatedAt = now,
            Items = items,
            StatusHistory =
            [
                new OrderStatusHistory
                {
                    Id = Guid.NewGuid(),
                    OrderId = orderId,
                    PreviousStatus = "None",
                    NewStatus = OrderStatus.Pending.ToString(),
                    Note = note,
                    Actor = "OrderApi",
                    OccurredAt = now
                }
            ]
        };

        var statusEvent = new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            PreviousStatus: "None",
            NewStatus: OrderStatus.Pending.ToString(),
            Note: order.StatusNote,
            TotalAmount: order.TotalAmount,
            OccurredAt: now,
            CorrelationId: correlationId);

        var processMessage = new ProcessOrderMessage(
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            CreatedAt: order.CreatedAt,
            CorrelationId: correlationId);

        var outboxItems = new List<OutboxMessage>
        {
            CreateOutboxMessage(
                nameof(OrderStatusChangedEvent),
                RabbitMqTopology.OrderEventsExchange,
                RabbitMqTopology.OrderStatusChangedRoutingKey,
                statusEvent,
                correlationId,
                now),
            CreateOutboxMessage(
                nameof(ProcessOrderMessage),
                string.Empty,
                RabbitMqTopology.OrderProcessQueue,
                processMessage,
                correlationId,
                now)
        };

        return (order, statusEvent, processMessage, outboxItems);
    }

    private static OutboxMessage CreateOutboxMessage<T>(
        string messageType,
        string exchange,
        string routingKey,
        T payload,
        string? correlationId,
        DateTime createdAt) => new()
        {
            Id = Guid.NewGuid(),
            MessageType = messageType,
            Exchange = exchange,
            RoutingKey = routingKey,
            PayloadJson = JsonSerializer.Serialize(payload, JsonOptions),
            CorrelationId = correlationId,
            CreatedAt = createdAt
        };

    private void TryDispatchOutboxImmediately(OutboxMessage outbox, Action publishAction)
    {
        try
        {
            publishAction();
            outbox.ProcessedAt = DateTime.UtcNow;
            outbox.LastError = null;
        }
        catch (Exception ex)
        {
            outbox.RetryCount++;
            outbox.LastError = ex.Message.Length > 480 ? ex.Message[..480] : ex.Message;
            _logger.LogWarning(ex, "Immediate dispatch failed for outbox message {OutboxId}; relay will retry.", outbox.Id);
        }
    }
}
