using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Shared.Contracts;
using Shared.Data;
using Shared.Entities;

namespace OrderWorker;

public interface IOrderStatusEventPublisher
{
    void PublishStatusChanged(OrderStatusChangedEvent statusEvent);
}

public interface IOrderProcessor
{
    Task<bool> ProcessOrderAsync(ProcessOrderMessage message, CancellationToken cancellationToken = default);
    (bool IsSuccess, string Note) EvaluateOrder(Order order);
}

public class OrderProcessor : IOrderProcessor
{
    private readonly OrderDbContext _db;
    private readonly IOrderStatusEventPublisher _eventPublisher;
    private readonly WorkerOptions _workerOptions;
    private readonly ILogger<OrderProcessor> _logger;

    public OrderProcessor(
        OrderDbContext db,
        IOrderStatusEventPublisher eventPublisher,
        IOptions<WorkerOptions> workerOptions,
        ILogger<OrderProcessor> logger)
    {
        _db = db;
        _eventPublisher = eventPublisher;
        _workerOptions = workerOptions.Value;
        _logger = logger;
    }

    public async Task<bool> ProcessOrderAsync(ProcessOrderMessage message, CancellationToken cancellationToken = default)
    {
        var workerId = _workerOptions.ResolveWorkerId();
        var stopwatch = Stopwatch.StartNew();

        _logger.LogInformation(
            "[{WorkerId}] Received order {OrderId} for customer {Customer} (CorrelationId: {CorrelationId})",
            workerId,
            message.OrderId,
            message.CustomerName,
            message.CorrelationId ?? "-");

        var order = await _db.Orders
            .Include(o => o.Items)
            .Include(o => o.StatusHistory)
            .AsSplitQuery()
            .FirstOrDefaultAsync(o => o.Id == message.OrderId, cancellationToken);

        if (order is null)
        {
            _logger.LogWarning("[{WorkerId}] Order {OrderId} not found in database. Skipping.", workerId, message.OrderId);
            return true;
        }

        if (order.Status is OrderStatus.Completed or OrderStatus.Failed or OrderStatus.Cancelled)
        {
            _logger.LogInformation(
                "[{WorkerId}] Order {OrderId} already finalized ({Status}). Skipping.",
                workerId,
                order.Id,
                order.Status);
            return true;
        }

        var effectiveCorrelationId = !string.IsNullOrWhiteSpace(order.CorrelationId)
            ? order.CorrelationId
            : string.IsNullOrWhiteSpace(message.CorrelationId)
                ? null
                : message.CorrelationId;

        if (order.Status == OrderStatus.Pending)
        {
            var processingNote = $"Worker '{workerId}' picked up the order and started processing.";
            var claimTime = DateTime.UtcNow;

            if (_db.Database.IsRelational())
            {
                var claimedRows = await _db.Database.ExecuteSqlInterpolatedAsync(
                    $"""
                     UPDATE orders
                     SET "Status" = {nameof(OrderStatus.Processing)},
                         "StatusNote" = {processingNote},
                         "ProcessedByWorker" = {workerId},
                         "CorrelationId" = COALESCE(NULLIF("CorrelationId", ''), {effectiveCorrelationId}),
                         "UpdatedAt" = {claimTime}
                     WHERE "Id" = {order.Id} AND "Status" = {nameof(OrderStatus.Pending)}
                     """,
                    cancellationToken);

                if (claimedRows == 0)
                {
                    _logger.LogInformation(
                        "[{WorkerId}] Order {OrderId} was already claimed by another worker. Skipping.",
                        workerId,
                        order.Id);
                    return true;
                }

                _db.OrderStatusHistories.Add(new OrderStatusHistory
                {
                    Id = Guid.NewGuid(),
                    OrderId = order.Id,
                    PreviousStatus = nameof(OrderStatus.Pending),
                    NewStatus = nameof(OrderStatus.Processing),
                    Note = processingNote,
                    Actor = workerId,
                    OccurredAt = claimTime
                });
                await _db.SaveChangesAsync(cancellationToken);

                _db.ChangeTracker.Clear();
                order = await _db.Orders
                    .Include(o => o.Items)
                    .FirstAsync(o => o.Id == message.OrderId, cancellationToken);

                TryPublishStatusChanged(new OrderStatusChangedEvent(
                    EventId: Guid.NewGuid(),
                    OrderId: order.Id,
                    CustomerName: order.CustomerName,
                    PreviousStatus: nameof(OrderStatus.Pending),
                    NewStatus: nameof(OrderStatus.Processing),
                    Note: processingNote,
                    TotalAmount: order.TotalAmount,
                    OccurredAt: claimTime,
                    CorrelationId: order.CorrelationId,
                    WorkerId: workerId,
                    ProcessingDurationMs: null), workerId);
            }
            else
            {
                order.CorrelationId = effectiveCorrelationId;
                order.ProcessedByWorker = workerId;

                await TransitionOrderStatusAsync(
                    order,
                    OrderStatus.Processing,
                    processingNote,
                    workerId,
                    durationMs: null,
                    cancellationToken);
            }
        }
        else
        {
            _logger.LogInformation(
                "[{WorkerId}] Order {OrderId} is currently in status {Status}. Skipping.",
                workerId,
                order.Id,
                order.Status);
            return true;
        }

        if (_workerOptions.ProcessingDelayMs > 0)
        {
            await Task.Delay(_workerOptions.ProcessingDelayMs, cancellationToken);
        }

        var (isSuccess, finalNote, reservedItems) = await EvaluateAndReserveInventoryAsync(order, cancellationToken);
        var finalStatus = isSuccess ? OrderStatus.Completed : OrderStatus.Failed;

        stopwatch.Stop();
        order.ProcessingDurationMs = stopwatch.ElapsedMilliseconds;

        try
        {
            await TransitionOrderStatusAsync(
                order,
                finalStatus,
                finalNote,
                workerId,
                order.ProcessingDurationMs,
                cancellationToken);
        }
        catch (Exception ex)
        {
            if (reservedItems.Count > 0)
            {
                _logger.LogWarning(
                    ex,
                    "[{WorkerId}] Failed to persist final status for order {OrderId}. Compensating {Count} reserved inventory items.",
                    workerId,
                    order.Id,
                    reservedItems.Count);
                try
                {
                    await CompensateStockAsync(reservedItems, CancellationToken.None);
                }
                catch (Exception compEx)
                {
                    _logger.LogError(
                        compEx,
                        "[{WorkerId}] Failed to compensate reserved inventory for order {OrderId} after persistence failure.",
                        workerId,
                        order.Id);
                }
            }

            throw;
        }

        _logger.LogInformation(
            "[{WorkerId}] Finished order {OrderId} with status {Status} in {ElapsedMs}ms",
            workerId,
            order.Id,
            finalStatus,
            order.ProcessingDurationMs);
        return true;
    }

    public (bool IsSuccess, string Note) EvaluateOrder(Order order)
    {
        var basicError = ValidateBasicRules(order);
        if (basicError is not null)
        {
            return (false, basicError);
        }

        if (_workerOptions.SimulatedFailureRate > 0 &&
            Random.Shared.NextDouble() < _workerOptions.SimulatedFailureRate)
        {
            return (false, "Payment authorization failed during simulated processing.");
        }

        return (true, "Order verified, paid, and completed successfully.");
    }

    private static string? ValidateBasicRules(Order order, IReadOnlyCollection<Product>? catalogProducts = null)
    {
        if (order.Items.Count == 0)
        {
            return "Order validation failed: no items found.";
        }

        var invalidItem = order.Items.FirstOrDefault(i => i.Quantity <= 0 || i.UnitPrice <= 0);
        if (invalidItem is not null)
        {
            return $"Order validation failed: item '{invalidItem.ProductName}' has invalid quantity or unit price.";
        }

        var overLimitItem = order.Items.FirstOrDefault(i => i.Quantity > 100);
        if (overLimitItem is not null)
        {
            return $"Insufficient inventory for '{overLimitItem.ProductName}' (requested {overLimitItem.Quantity}, max 100).";
        }

        var unavailableItem = order.Items.FirstOrDefault(i =>
        {
            var isCatalogProduct = catalogProducts is not null && catalogProducts.Any(p =>
                string.Equals(p.Name.Trim(), i.ProductName.Trim(), StringComparison.OrdinalIgnoreCase));
            if (isCatalogProduct)
            {
                return false;
            }

            return i.ProductName.Contains("fail", StringComparison.OrdinalIgnoreCase) ||
                   i.ProductName.Contains("outofstock", StringComparison.OrdinalIgnoreCase) ||
                   i.ProductName.Contains("hết hàng", StringComparison.OrdinalIgnoreCase);
        });
        if (unavailableItem is not null)
        {
            return $"Product '{unavailableItem.ProductName}' is currently out of stock.";
        }

        return null;
    }

    private async Task<(bool IsSuccess, string Note, List<(Product Product, int Quantity)> ReservedItems)> EvaluateAndReserveInventoryAsync(
        Order order,
        CancellationToken cancellationToken)
    {
        var catalogProducts = await _db.Products.ToListAsync(cancellationToken);
        var basicError = ValidateBasicRules(order, catalogProducts);
        if (basicError is not null)
        {
            return (false, basicError, []);
        }

        // Check catalog inventory for matching products and reserve stock atomically (Saga step 1)
        var reserved = new List<(Product Product, int Quantity)>();
        var isRelational = _db.Database.IsRelational();

        foreach (var item in order.Items)
        {
            var matched = catalogProducts.FirstOrDefault(p =>
                string.Equals(p.Name.Trim(), item.ProductName.Trim(), StringComparison.OrdinalIgnoreCase));

            if (matched is null)
            {
                continue;
            }

            if (isRelational)
            {
                var now = DateTime.UtcNow;
                var updatedRows = await _db.Database.ExecuteSqlInterpolatedAsync(
                    $"""
                     UPDATE products
                     SET "StockQuantity" = "StockQuantity" - {item.Quantity},
                         "UpdatedAt" = {now}
                     WHERE "Id" = {matched.Id} AND "StockQuantity" >= {item.Quantity}
                     """,
                    cancellationToken);

                if (updatedRows == 0)
                {
                    await CompensateStockAsync(reserved, cancellationToken);
                    var currentStock = await _db.Products
                        .AsNoTracking()
                        .Where(p => p.Id == matched.Id)
                        .Select(p => p.StockQuantity)
                        .FirstOrDefaultAsync(cancellationToken);
                    return (false, $"Insufficient catalog inventory for '{matched.Name}' (available {currentStock}, requested {item.Quantity}).", []);
                }

                reserved.Add((matched, item.Quantity));
            }
            else
            {
                if (matched.StockQuantity < item.Quantity)
                {
                    await CompensateStockAsync(reserved, cancellationToken);
                    return (false, $"Insufficient catalog inventory for '{matched.Name}' (available {matched.StockQuantity}, requested {item.Quantity}).", []);
                }

                matched.StockQuantity -= item.Quantity;
                matched.UpdatedAt = DateTime.UtcNow;
                reserved.Add((matched, item.Quantity));
            }
        }

        // Simulate payment authorization (Saga step 2)
        if (_workerOptions.SimulatedFailureRate > 0 &&
            Random.Shared.NextDouble() < _workerOptions.SimulatedFailureRate)
        {
            if (reserved.Count > 0)
            {
                await CompensateStockAsync(reserved, cancellationToken);
                return (false, "Payment authorization failed during simulated processing. Reserved inventory was compensated.", []);
            }

            return (false, "Payment authorization failed during simulated processing.", []);
        }

        var note = reserved.Count > 0
            ? $"Order verified, inventory reserved ({reserved.Count} catalog SKU), paid, and completed successfully."
            : "Order verified, paid, and completed successfully.";

        return (true, note, reserved);
    }

    private async Task CompensateStockAsync(List<(Product Product, int Quantity)> reserved, CancellationToken cancellationToken)
    {
        if (reserved.Count == 0)
        {
            return;
        }

        var now = DateTime.UtcNow;
        if (_db.Database.IsRelational())
        {
            foreach (var (product, qty) in reserved)
            {
                await _db.Database.ExecuteSqlInterpolatedAsync(
                    $"""
                     UPDATE products
                     SET "StockQuantity" = "StockQuantity" + {qty},
                         "UpdatedAt" = {now}
                     WHERE "Id" = {product.Id}
                     """,
                    cancellationToken);
            }
            return;
        }

        foreach (var (product, qty) in reserved)
        {
            product.StockQuantity += qty;
            product.UpdatedAt = now;
        }
    }

    private async Task TransitionOrderStatusAsync(
        Order order,
        OrderStatus newStatus,
        string note,
        string workerId,
        long? durationMs,
        CancellationToken cancellationToken)
    {
        var previousStatus = order.Status.ToString();
        var now = DateTime.UtcNow;

        order.Status = newStatus;
        order.StatusNote = note;
        order.UpdatedAt = now;

        _db.OrderStatusHistories.Add(new OrderStatusHistory
        {
            Id = Guid.NewGuid(),
            OrderId = order.Id,
            PreviousStatus = previousStatus,
            NewStatus = newStatus.ToString(),
            Note = note,
            Actor = workerId,
            OccurredAt = now
        });

        await _db.SaveChangesAsync(cancellationToken);

        var statusEvent = new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            PreviousStatus: previousStatus,
            NewStatus: newStatus.ToString(),
            Note: note,
            TotalAmount: order.TotalAmount,
            OccurredAt: now,
            CorrelationId: order.CorrelationId,
            WorkerId: workerId,
            ProcessingDurationMs: durationMs);

        TryPublishStatusChanged(statusEvent, workerId);

        _logger.LogInformation(
            "[{WorkerId}] Order {OrderId} transitioned: {Previous} -> {New}",
            workerId,
            order.Id,
            previousStatus,
            newStatus);
    }

    private void TryPublishStatusChanged(OrderStatusChangedEvent statusEvent, string workerId)
    {
        try
        {
            _eventPublisher.PublishStatusChanged(statusEvent);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                ex,
                "[{WorkerId}] Failed to publish status change event ({Previous} -> {New}) for order {OrderId} after database commit.",
                workerId,
                statusEvent.PreviousStatus,
                statusEvent.NewStatus,
                statusEvent.OrderId);
        }
    }
}
