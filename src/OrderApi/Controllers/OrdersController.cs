using System.Security.Claims;
using System.Text.Json;
using Microsoft.AspNetCore.Authorization;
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
[Authorize]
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

        var (currentUserId, currentUsername, isAdmin) = GetCurrentUserContext();
        if (!currentUserId.HasValue)
        {
            return Unauthorized(new { message = "Invalid user identity claim." });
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
                .AsSplitQuery()
                .Include(o => o.Items)
                .Include(o => o.StatusHistory)
                .FirstOrDefaultAsync(o => o.IdempotencyKey == idempotencyKey, cancellationToken);

            if (existing is not null)
            {
                if (!CanAccessOrder(existing, currentUserId, isAdmin))
                {
                    return Conflict(new { message = "Idempotency-Key is already used by another account." });
                }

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

        var (order, statusEvent, processMessage, outboxItems) =
            BuildNewOrderAggregate(request, correlationId, idempotencyKey, currentUserId.Value, currentUsername);

        _db.Orders.Add(order);
        _db.OutboxMessages.AddRange(outboxItems);
        try
        {
            await _db.SaveChangesAsync(cancellationToken);
        }
        catch (DbUpdateException) when (idempotencyKey is not null)
        {
            _db.ChangeTracker.Clear();

            var concurrentExisting = await _db.Orders
                .AsNoTracking()
                .AsSplitQuery()
                .Include(o => o.Items)
                .Include(o => o.StatusHistory)
                .FirstOrDefaultAsync(o => o.IdempotencyKey == idempotencyKey, cancellationToken);

            if (concurrentExisting is not null)
            {
                if (!CanAccessOrder(concurrentExisting, currentUserId, isAdmin))
                {
                    return Conflict(new { message = "Idempotency-Key is already used by another account." });
                }

                if (Response is not null)
                {
                    Response.Headers["X-Idempotent-Replay"] = "true";
                }
                _logger.LogInformation(
                    "Concurrent idempotent replay for key {IdempotencyKey} -> returning existing order {OrderId}",
                    idempotencyKey,
                    concurrentExisting.Id);
                return Ok(concurrentExisting.ToResponse());
            }

            throw;
        }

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

        var (currentUserId, currentUsername, _) = GetCurrentUserContext();
        if (!currentUserId.HasValue)
        {
            return Unauthorized(new { message = "Invalid user identity claim." });
        }

        var correlationId = ResolveCorrelationId();
        var aggregates = request.Orders
            .Select(req => BuildNewOrderAggregate(req, correlationId, idempotencyKey: null, currentUserId.Value, currentUsername))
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
        var (currentUserId, _, isAdmin) = GetCurrentUserContext();
        if (!currentUserId.HasValue)
        {
            return Unauthorized(new { message = "Invalid user identity claim." });
        }

        var query = _db.Orders
            .AsNoTracking()
            .AsSplitQuery()
            .Include(o => o.Items)
            .Include(o => o.StatusHistory)
            .AsQueryable();

        if (!isAdmin)
        {
            query = query.Where(o => o.UserId == currentUserId.Value);
        }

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
        var (currentUserId, _, isAdmin) = GetCurrentUserContext();
        if (!currentUserId.HasValue)
        {
            return Unauthorized(new { message = "Invalid user identity claim." });
        }

        var order = await _db.Orders
            .AsNoTracking()
            .AsSplitQuery()
            .Include(o => o.Items)
            .Include(o => o.StatusHistory)
            .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

        if (order is null)
        {
            return NotFound(new { message = $"Order '{id}' not found." });
        }

        if (!CanAccessOrder(order, currentUserId, isAdmin))
        {
            return Forbid();
        }

        return Ok(order.ToResponse());
    }

    /// <summary>
    /// Cập nhật thông tin đơn hàng khi đơn đang ở trạng thái Pending.
    /// </summary>
    [HttpPut("{id:guid}")]
    [EnableRateLimiting("orders-write")]
    [ProducesResponseType(typeof(OrderResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    [ProducesResponseType(StatusCodes.Status409Conflict)]
    public async Task<ActionResult<OrderResponse>> UpdateOrder(
        Guid id,
        [FromBody] UpdateOrderRequest request,
        CancellationToken cancellationToken = default)
    {
        var (currentUserId, currentUsername, isAdmin) = GetCurrentUserContext();
        if (!currentUserId.HasValue)
        {
            return Unauthorized(new { message = "Invalid user identity claim." });
        }

        var validationError = ValidateOrderPayload(request?.CustomerName, request?.Items);
        if (validationError is not null)
        {
            return BadRequest(new { message = validationError });
        }

        if (_db.Database.IsRelational())
        {
            ActionResult<OrderResponse>? errorResult = null;
            Order? reloadedOrder = null;
            OrderStatusChangedEvent? statusEvt = null;
            OutboxMessage? outbox = null;

            var strategy = _db.Database.CreateExecutionStrategy();
            await strategy.ExecuteAsync(async () =>
            {
                errorResult = null;
                reloadedOrder = null;
                statusEvt = null;
                outbox = null;
                _db.ChangeTracker.Clear();

                await using var tx = await _db.Database.BeginTransactionAsync(cancellationToken);

                await _db.Database.ExecuteSqlInterpolatedAsync(
                    $"""SELECT 1 FROM orders WHERE "Id" = {id} FOR UPDATE""",
                    cancellationToken);

                var lockedOrder = await _db.Orders
                    .AsSplitQuery()
                    .Include(o => o.Items)
                    .Include(o => o.StatusHistory)
                    .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

                if (lockedOrder is null)
                {
                    errorResult = NotFound(new { message = $"Order '{id}' not found." });
                    return;
                }

                if (!CanAccessOrder(lockedOrder, currentUserId, isAdmin))
                {
                    errorResult = Forbid();
                    return;
                }

                if (lockedOrder.Status != OrderStatus.Pending)
                {
                    errorResult = Conflict(new
                    {
                        message = $"Only Pending orders can be edited. Current status is '{lockedOrder.Status}'."
                    });
                    return;
                }

                var txNow = DateTime.UtcNow;
                var txNote = "Order details updated before worker processing.";

                _db.OrderItems.RemoveRange(lockedOrder.Items);
                var txUpdatedItems = request!.Items.Select(i => new OrderItem
                {
                    Id = Guid.NewGuid(),
                    OrderId = lockedOrder.Id,
                    ProductName = i.ProductName.Trim(),
                    Quantity = i.Quantity,
                    UnitPrice = i.UnitPrice
                }).ToList();

                lockedOrder.Items = txUpdatedItems;
                _db.OrderItems.AddRange(txUpdatedItems);
                lockedOrder.CustomerName = request.CustomerName.Trim();
                lockedOrder.CustomerEmail = string.IsNullOrWhiteSpace(request.CustomerEmail) ? null : request.CustomerEmail.Trim();
                lockedOrder.TotalAmount = txUpdatedItems.Sum(i => i.Quantity * i.UnitPrice);
                lockedOrder.StatusNote = txNote;
                lockedOrder.UpdatedAt = txNow;

                _db.OrderStatusHistories.Add(new OrderStatusHistory
                {
                    Id = Guid.NewGuid(),
                    OrderId = lockedOrder.Id,
                    PreviousStatus = OrderStatus.Pending.ToString(),
                    NewStatus = OrderStatus.Pending.ToString(),
                    Note = txNote,
                    Actor = currentUsername,
                    OccurredAt = txNow
                });

                statusEvt = new OrderStatusChangedEvent(
                    EventId: Guid.NewGuid(),
                    OrderId: lockedOrder.Id,
                    CustomerName: lockedOrder.CustomerName,
                    PreviousStatus: OrderStatus.Pending.ToString(),
                    NewStatus: OrderStatus.Pending.ToString(),
                    Note: txNote,
                    TotalAmount: lockedOrder.TotalAmount,
                    OccurredAt: txNow,
                    CorrelationId: lockedOrder.CorrelationId);

                outbox = CreateOutboxMessage(
                    nameof(OrderStatusChangedEvent),
                    RabbitMqTopology.OrderEventsExchange,
                    RabbitMqTopology.OrderStatusChangedRoutingKey,
                    statusEvt,
                    lockedOrder.CorrelationId,
                    txNow);

                _db.OutboxMessages.Add(outbox);
                await _db.SaveChangesAsync(cancellationToken);

                reloadedOrder = await _db.Orders
                    .AsNoTracking()
                    .AsSplitQuery()
                    .Include(o => o.Items)
                    .Include(o => o.StatusHistory)
                    .FirstAsync(o => o.Id == id, cancellationToken);

                await tx.CommitAsync(cancellationToken);
            });

            if (errorResult is not null)
            {
                return errorResult;
            }

            TryDispatchOutboxImmediately(outbox!, () => _publisher.PublishStatusChanged(statusEvt!));
            await _db.SaveChangesAsync(CancellationToken.None);

            _logger.LogInformation("Updated Pending order {OrderId} by {Username}", id, currentUsername);
            return Ok(reloadedOrder!.ToResponse());
        }

        var order = await _db.Orders
            .AsSplitQuery()
            .Include(o => o.Items)
            .Include(o => o.StatusHistory)
            .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

        if (order is null)
        {
            return NotFound(new { message = $"Order '{id}' not found." });
        }

        if (!CanAccessOrder(order, currentUserId, isAdmin))
        {
            return Forbid();
        }

        if (order.Status != OrderStatus.Pending)
        {
            return Conflict(new
            {
                message = $"Only Pending orders can be edited. Current status is '{order.Status}'."
            });
        }

        var now = DateTime.UtcNow;
        var note = "Order details updated before worker processing.";

        _db.OrderItems.RemoveRange(order.Items);
        var updatedItems = request!.Items.Select(i => new OrderItem
        {
            Id = Guid.NewGuid(),
            OrderId = order.Id,
            ProductName = i.ProductName.Trim(),
            Quantity = i.Quantity,
            UnitPrice = i.UnitPrice
        }).ToList();

        order.Items = updatedItems;
        _db.OrderItems.AddRange(updatedItems);
        order.CustomerName = request.CustomerName.Trim();
        order.CustomerEmail = string.IsNullOrWhiteSpace(request.CustomerEmail) ? null : request.CustomerEmail.Trim();
        order.TotalAmount = updatedItems.Sum(i => i.Quantity * i.UnitPrice);
        order.StatusNote = note;
        order.UpdatedAt = now;

        _db.OrderStatusHistories.Add(new OrderStatusHistory
        {
            Id = Guid.NewGuid(),
            OrderId = order.Id,
            PreviousStatus = OrderStatus.Pending.ToString(),
            NewStatus = OrderStatus.Pending.ToString(),
            Note = note,
            Actor = currentUsername,
            OccurredAt = now
        });

        var inMemStatusEvt = new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            PreviousStatus: OrderStatus.Pending.ToString(),
            NewStatus: OrderStatus.Pending.ToString(),
            Note: note,
            TotalAmount: order.TotalAmount,
            OccurredAt: now,
            CorrelationId: order.CorrelationId);

        var inMemOutbox = CreateOutboxMessage(
            nameof(OrderStatusChangedEvent),
            RabbitMqTopology.OrderEventsExchange,
            RabbitMqTopology.OrderStatusChangedRoutingKey,
            inMemStatusEvt,
            order.CorrelationId,
            now);

        _db.OutboxMessages.Add(inMemOutbox);
        await _db.SaveChangesAsync(cancellationToken);

        TryDispatchOutboxImmediately(inMemOutbox, () => _publisher.PublishStatusChanged(inMemStatusEvt));
        await _db.SaveChangesAsync(CancellationToken.None);

        _logger.LogInformation("Updated Pending order {OrderId} by {Username}", order.Id, currentUsername);
        return Ok(order.ToResponse());
    }

    /// <summary>
    /// Xóa đơn hàng (không cho phép xóa khi Worker đang xử lý).
    /// </summary>
    [HttpDelete("{id:guid}")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    [ProducesResponseType(StatusCodes.Status409Conflict)]
    public async Task<IActionResult> DeleteOrder(
        Guid id,
        CancellationToken cancellationToken = default)
    {
        var (currentUserId, currentUsername, isAdmin) = GetCurrentUserContext();
        if (!currentUserId.HasValue)
        {
            return Unauthorized(new { message = "Invalid user identity claim." });
        }

        if (_db.Database.IsRelational())
        {
            var existing = await _db.Orders
                .AsNoTracking()
                .Select(o => new { o.Id, o.UserId, o.Status })
                .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

            if (existing is null)
            {
                return NotFound(new { message = $"Order '{id}' not found." });
            }

            if (!isAdmin && existing.UserId != currentUserId.Value)
            {
                return Forbid();
            }

            if (existing.Status == OrderStatus.Processing)
            {
                return Conflict(new
                {
                    message = "Cannot delete an order while it is currently being processed by a worker."
                });
            }

            var deletedRows = await _db.Database.ExecuteSqlInterpolatedAsync(
                $"""
                 DELETE FROM orders
                 WHERE "Id" = {id} AND "Status" <> {nameof(OrderStatus.Processing)}
                 """,
                cancellationToken);

            if (deletedRows == 0)
            {
                var stillExists = await _db.Orders
                    .AsNoTracking()
                    .AnyAsync(o => o.Id == id, cancellationToken);

                if (!stillExists)
                {
                    return NotFound(new { message = $"Order '{id}' not found." });
                }

                return Conflict(new
                {
                    message = "Cannot delete an order while it is currently being processed by a worker."
                });
            }

            _logger.LogInformation("Deleted order {OrderId} by {Username}", id, currentUsername);
            return Ok(new { id, message = "Order deleted successfully." });
        }

        var order = await _db.Orders.FirstOrDefaultAsync(o => o.Id == id, cancellationToken);
        if (order is null)
        {
            return NotFound(new { message = $"Order '{id}' not found." });
        }

        if (!CanAccessOrder(order, currentUserId, isAdmin))
        {
            return Forbid();
        }

        if (order.Status == OrderStatus.Processing)
        {
            return Conflict(new
            {
                message = "Cannot delete an order while it is currently being processed by a worker."
            });
        }

        _db.Orders.Remove(order);
        await _db.SaveChangesAsync(cancellationToken);

        _logger.LogInformation("Deleted order {OrderId} by {Username}", id, currentUsername);
        return Ok(new { id, message = "Order deleted successfully." });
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
        var (currentUserId, currentUsername, isAdmin) = GetCurrentUserContext();
        if (!currentUserId.HasValue)
        {
            return Unauthorized(new { message = "Invalid user identity claim." });
        }

        if (_db.Database.IsRelational())
        {
            ActionResult<OrderResponse>? errorResult = null;
            Order? reloadedOrder = null;
            OrderStatusChangedEvent? statusEvt = null;
            OutboxMessage? outbox = null;

            var strategy = _db.Database.CreateExecutionStrategy();
            await strategy.ExecuteAsync(async () =>
            {
                errorResult = null;
                reloadedOrder = null;
                statusEvt = null;
                outbox = null;
                _db.ChangeTracker.Clear();

                await using var tx = await _db.Database.BeginTransactionAsync(cancellationToken);

                var existing = await _db.Orders
                    .AsNoTracking()
                    .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

                if (existing is null)
                {
                    errorResult = NotFound(new { message = $"Order '{id}' not found." });
                    return;
                }

                if (!CanAccessOrder(existing, currentUserId, isAdmin))
                {
                    errorResult = Forbid();
                    return;
                }

                if (existing.Status != OrderStatus.Pending)
                {
                    errorResult = Conflict(new
                    {
                        message = $"Only Pending orders can be cancelled. Current status is '{existing.Status}'."
                    });
                    return;
                }

                var txNow = DateTime.UtcNow;
                var txNote = "Order cancelled by user before worker processing.";
                var updatedRows = await _db.Database.ExecuteSqlInterpolatedAsync(
                    $"""
                     UPDATE orders
                     SET "Status" = {nameof(OrderStatus.Cancelled)},
                         "StatusNote" = {txNote},
                         "UpdatedAt" = {txNow}
                     WHERE "Id" = {id} AND "Status" = {nameof(OrderStatus.Pending)}
                     """,
                    cancellationToken);

                if (updatedRows == 0)
                {
                    await tx.RollbackAsync(cancellationToken);
                    var latest = await _db.Orders
                        .AsNoTracking()
                        .Select(o => new { o.Id, o.Status })
                        .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

                    errorResult = latest is null
                        ? NotFound(new { message = $"Order '{id}' not found." })
                        : Conflict(new
                        {
                            message = $"Only Pending orders can be cancelled. Current status is '{latest.Status}'."
                        });
                    return;
                }

                _db.OrderStatusHistories.Add(new OrderStatusHistory
                {
                    Id = Guid.NewGuid(),
                    OrderId = id,
                    PreviousStatus = OrderStatus.Pending.ToString(),
                    NewStatus = OrderStatus.Cancelled.ToString(),
                    Note = txNote,
                    Actor = currentUsername,
                    OccurredAt = txNow
                });

                statusEvt = new OrderStatusChangedEvent(
                    EventId: Guid.NewGuid(),
                    OrderId: id,
                    CustomerName: existing.CustomerName,
                    PreviousStatus: OrderStatus.Pending.ToString(),
                    NewStatus: OrderStatus.Cancelled.ToString(),
                    Note: txNote,
                    TotalAmount: existing.TotalAmount,
                    OccurredAt: txNow,
                    CorrelationId: existing.CorrelationId);

                outbox = CreateOutboxMessage(
                    nameof(OrderStatusChangedEvent),
                    RabbitMqTopology.OrderEventsExchange,
                    RabbitMqTopology.OrderStatusChangedRoutingKey,
                    statusEvt,
                    existing.CorrelationId,
                    txNow);

                _db.OutboxMessages.Add(outbox);
                await _db.SaveChangesAsync(cancellationToken);

                reloadedOrder = await _db.Orders
                    .AsNoTracking()
                    .AsSplitQuery()
                    .Include(o => o.Items)
                    .Include(o => o.StatusHistory)
                    .FirstAsync(o => o.Id == id, cancellationToken);

                await tx.CommitAsync(cancellationToken);
            });

            if (errorResult is not null)
            {
                return errorResult;
            }

            TryDispatchOutboxImmediately(outbox!, () => _publisher.PublishStatusChanged(statusEvt!));
            await _db.SaveChangesAsync(CancellationToken.None);

            return Ok(reloadedOrder!.ToResponse());
        }

        var order = await _db.Orders
            .AsSplitQuery()
            .Include(o => o.Items)
            .Include(o => o.StatusHistory)
            .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

        if (order is null)
        {
            return NotFound(new { message = $"Order '{id}' not found." });
        }

        if (!CanAccessOrder(order, currentUserId, isAdmin))
        {
            return Forbid();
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
            Actor = currentUsername,
            OccurredAt = now
        });

        var inMemStatusEvt = new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            PreviousStatus: OrderStatus.Pending.ToString(),
            NewStatus: OrderStatus.Cancelled.ToString(),
            Note: note,
            TotalAmount: order.TotalAmount,
            OccurredAt: now,
            CorrelationId: order.CorrelationId);

        var inMemOutbox = CreateOutboxMessage(
            nameof(OrderStatusChangedEvent),
            RabbitMqTopology.OrderEventsExchange,
            RabbitMqTopology.OrderStatusChangedRoutingKey,
            inMemStatusEvt,
            order.CorrelationId,
            now);

        _db.OutboxMessages.Add(inMemOutbox);
        await _db.SaveChangesAsync(cancellationToken);

        TryDispatchOutboxImmediately(inMemOutbox, () => _publisher.PublishStatusChanged(inMemStatusEvt));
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
        var (currentUserId, currentUsername, isAdmin) = GetCurrentUserContext();
        if (!currentUserId.HasValue)
        {
            return Unauthorized(new { message = "Invalid user identity claim." });
        }

        if (_db.Database.IsRelational())
        {
            ActionResult<OrderResponse>? errorResult = null;
            Order? reloadedOrder = null;
            OrderStatusChangedEvent? statusEvt = null;
            ProcessOrderMessage? processMsg = null;
            OutboxMessage? outboxStatus = null;
            OutboxMessage? outboxProcess = null;

            var strategy = _db.Database.CreateExecutionStrategy();
            await strategy.ExecuteAsync(async () =>
            {
                errorResult = null;
                reloadedOrder = null;
                statusEvt = null;
                processMsg = null;
                outboxStatus = null;
                outboxProcess = null;
                _db.ChangeTracker.Clear();

                await using var tx = await _db.Database.BeginTransactionAsync(cancellationToken);

                var existing = await _db.Orders
                    .AsNoTracking()
                    .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

                if (existing is null)
                {
                    errorResult = NotFound(new { message = $"Order '{id}' not found." });
                    return;
                }

                if (!CanAccessOrder(existing, currentUserId, isAdmin))
                {
                    errorResult = Forbid();
                    return;
                }

                if (existing.Status is not (OrderStatus.Failed or OrderStatus.Cancelled))
                {
                    errorResult = Conflict(new
                    {
                        message = $"Only Failed or Cancelled orders can be retried. Current status is '{existing.Status}'."
                    });
                    return;
                }

                var txNow = DateTime.UtcNow;
                var txPreviousStatus = existing.Status.ToString();
                var txNote = "Order requeued for processing.";

                var updatedRows = await _db.Database.ExecuteSqlInterpolatedAsync(
                    $"""
                     UPDATE orders
                     SET "Status" = {nameof(OrderStatus.Pending)},
                         "StatusNote" = {txNote},
                         "ProcessedByWorker" = NULL,
                         "ProcessingDurationMs" = NULL,
                         "UpdatedAt" = {txNow}
                     WHERE "Id" = {id} AND ("Status" = {nameof(OrderStatus.Failed)} OR "Status" = {nameof(OrderStatus.Cancelled)})
                     """,
                    cancellationToken);

                if (updatedRows == 0)
                {
                    await tx.RollbackAsync(cancellationToken);
                    var latest = await _db.Orders
                        .AsNoTracking()
                        .Select(o => new { o.Id, o.Status })
                        .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

                    errorResult = latest is null
                        ? NotFound(new { message = $"Order '{id}' not found." })
                        : Conflict(new
                        {
                            message = $"Only Failed or Cancelled orders can be retried. Current status is '{latest.Status}'."
                        });
                    return;
                }

                _db.OrderStatusHistories.Add(new OrderStatusHistory
                {
                    Id = Guid.NewGuid(),
                    OrderId = id,
                    PreviousStatus = txPreviousStatus,
                    NewStatus = OrderStatus.Pending.ToString(),
                    Note = txNote,
                    Actor = currentUsername,
                    OccurredAt = txNow
                });

                statusEvt = new OrderStatusChangedEvent(
                    EventId: Guid.NewGuid(),
                    OrderId: id,
                    CustomerName: existing.CustomerName,
                    PreviousStatus: txPreviousStatus,
                    NewStatus: OrderStatus.Pending.ToString(),
                    Note: txNote,
                    TotalAmount: existing.TotalAmount,
                    OccurredAt: txNow,
                    CorrelationId: existing.CorrelationId);

                processMsg = new ProcessOrderMessage(
                    OrderId: id,
                    CustomerName: existing.CustomerName,
                    CreatedAt: existing.CreatedAt,
                    CorrelationId: existing.CorrelationId);

                outboxStatus = CreateOutboxMessage(
                    nameof(OrderStatusChangedEvent),
                    RabbitMqTopology.OrderEventsExchange,
                    RabbitMqTopology.OrderStatusChangedRoutingKey,
                    statusEvt,
                    existing.CorrelationId,
                    txNow);

                outboxProcess = CreateOutboxMessage(
                    nameof(ProcessOrderMessage),
                    string.Empty,
                    RabbitMqTopology.OrderProcessQueue,
                    processMsg,
                    existing.CorrelationId,
                    txNow);

                _db.OutboxMessages.AddRange(outboxStatus, outboxProcess);
                await _db.SaveChangesAsync(cancellationToken);

                reloadedOrder = await _db.Orders
                    .AsNoTracking()
                    .AsSplitQuery()
                    .Include(o => o.Items)
                    .Include(o => o.StatusHistory)
                    .FirstAsync(o => o.Id == id, cancellationToken);

                await tx.CommitAsync(cancellationToken);
            });

            if (errorResult is not null)
            {
                return errorResult;
            }

            TryDispatchOutboxImmediately(outboxStatus!, () => _publisher.PublishStatusChanged(statusEvt!));
            TryDispatchOutboxImmediately(outboxProcess!, () => _publisher.PublishOrderToProcess(processMsg!));
            await _db.SaveChangesAsync(CancellationToken.None);

            return Ok(reloadedOrder!.ToResponse());
        }

        var order = await _db.Orders
            .AsSplitQuery()
            .Include(o => o.Items)
            .Include(o => o.StatusHistory)
            .FirstOrDefaultAsync(o => o.Id == id, cancellationToken);

        if (order is null)
        {
            return NotFound(new { message = $"Order '{id}' not found." });
        }

        if (!CanAccessOrder(order, currentUserId, isAdmin))
        {
            return Forbid();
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
            Actor = currentUsername,
            OccurredAt = now
        });

        var inMemStatusEvt = new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            PreviousStatus: previousStatus,
            NewStatus: OrderStatus.Pending.ToString(),
            Note: note,
            TotalAmount: order.TotalAmount,
            OccurredAt: now,
            CorrelationId: order.CorrelationId);

        var inMemProcessMsg = new ProcessOrderMessage(
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            CreatedAt: order.CreatedAt,
            CorrelationId: order.CorrelationId);

        var inMemOutboxStatus = CreateOutboxMessage(
            nameof(OrderStatusChangedEvent),
            RabbitMqTopology.OrderEventsExchange,
            RabbitMqTopology.OrderStatusChangedRoutingKey,
            inMemStatusEvt,
            order.CorrelationId,
            now);

        var inMemOutboxProcess = CreateOutboxMessage(
            nameof(ProcessOrderMessage),
            string.Empty,
            RabbitMqTopology.OrderProcessQueue,
            inMemProcessMsg,
            order.CorrelationId,
            now);

        _db.OutboxMessages.AddRange(inMemOutboxStatus, inMemOutboxProcess);
        await _db.SaveChangesAsync(cancellationToken);

        TryDispatchOutboxImmediately(inMemOutboxStatus, () => _publisher.PublishStatusChanged(inMemStatusEvt));
        TryDispatchOutboxImmediately(inMemOutboxProcess, () => _publisher.PublishOrderToProcess(inMemProcessMsg));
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
        var (currentUserId, _, isAdmin) = GetCurrentUserContext();
        if (!currentUserId.HasValue)
        {
            return Unauthorized(new { message = "Invalid user identity claim." });
        }

        var ordersQuery = _db.Orders.AsNoTracking();
        if (!isAdmin)
        {
            ordersQuery = ordersQuery.Where(o => o.UserId == currentUserId.Value);
        }

        var orders = await ordersQuery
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

    private (Guid? UserId, string Username, bool IsAdmin) GetCurrentUserContext()
    {
        var userIdRaw = User?.FindFirstValue(ClaimTypes.NameIdentifier);
        Guid? userId = Guid.TryParse(userIdRaw, out var parsed) ? parsed : null;
        var username = User?.FindFirstValue(ClaimTypes.Name) ?? "OrderApi";
        var isAdmin = User?.IsInRole(UserRoles.Admin) ?? false;
        return (userId, username, isAdmin);
    }

    private static bool CanAccessOrder(Order order, Guid? currentUserId, bool isAdmin)
        => isAdmin || (currentUserId.HasValue && order.UserId == currentUserId.Value);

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
        => ValidateOrderPayload(request?.CustomerName, request?.Items);

    private static string? ValidateOrderPayload(string? customerName, IReadOnlyCollection<CreateOrderItemRequest>? items)
    {
        if (string.IsNullOrWhiteSpace(customerName))
        {
            return "CustomerName is required.";
        }

        if (items is null || items.Count == 0)
        {
            return "At least one order item is required.";
        }

        foreach (var item in items)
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
        string? idempotencyKey,
        Guid? userId,
        string actor)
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
            UserId = userId,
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
                    Actor = actor,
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
