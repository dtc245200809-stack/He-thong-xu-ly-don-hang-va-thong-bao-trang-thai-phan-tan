using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using OrderWorker;
using Shared.Contracts;
using Shared.Data;
using Shared.Entities;
using Xunit;

namespace DistributedOrderSystem.Tests;

public class OrderWorkerTests
{
    [Fact]
    public async Task ProcessOrderAsync_ValidOrder_TransitionsPendingToProcessingToCompleted_AndEmitsEvents()
    {
        await using var db = CreateInMemoryDb();
        var order = CreatePendingOrder(
            customerName: "Nguyễn Minh Khôi",
            items:
            [
                new OrderItem { Id = Guid.NewGuid(), ProductName = "Màn hình 4K", Quantity = 2, UnitPrice = 8_000_000m }
            ]);
        db.Orders.Add(order);
        await db.SaveChangesAsync();

        var publisher = new RecordingStatusEventPublisher();
        var processor = CreateProcessor(db, publisher);

        var handled = await processor.ProcessOrderAsync(
            new ProcessOrderMessage(order.Id, order.CustomerName, order.CreatedAt));

        Assert.True(handled);

        var updated = await db.Orders.Include(o => o.Items).SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatus.Completed, updated.Status);
        Assert.Contains("completed successfully", updated.StatusNote, StringComparison.OrdinalIgnoreCase);
        Assert.Null(updated.ToResponse().FailureReason);

        Assert.Equal(2, publisher.Events.Count);
        Assert.Equal("Pending", publisher.Events[0].PreviousStatus);
        Assert.Equal("Processing", publisher.Events[0].NewStatus);
        Assert.Equal(order.Id, publisher.Events[0].OrderId);
        Assert.Equal(16_000_000m, publisher.Events[0].TotalAmount);

        Assert.Equal("Processing", publisher.Events[1].PreviousStatus);
        Assert.Equal("Completed", publisher.Events[1].NewStatus);
        Assert.Equal(order.Id, publisher.Events[1].OrderId);
    }

    [Fact]
    public async Task ProcessOrderAsync_QuantityOverLimit_TransitionsPendingToProcessingToFailed_AndEmitsEvents()
    {
        await using var db = CreateInMemoryDb();
        var order = CreatePendingOrder(
            customerName: "Phạm Quốc Bảo",
            items:
            [
                new OrderItem { Id = Guid.NewGuid(), ProductName = "Bàn phím cơ", Quantity = 150, UnitPrice = 1_000_000m }
            ]);
        db.Orders.Add(order);
        await db.SaveChangesAsync();

        var publisher = new RecordingStatusEventPublisher();
        var processor = CreateProcessor(db, publisher);

        var handled = await processor.ProcessOrderAsync(
            new ProcessOrderMessage(order.Id, order.CustomerName, order.CreatedAt));

        Assert.True(handled);

        var updated = await db.Orders.Include(o => o.Items).SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatus.Failed, updated.Status);
        Assert.Contains("Insufficient inventory", updated.StatusNote, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(updated.StatusNote, updated.ToResponse().FailureReason);

        Assert.Equal(2, publisher.Events.Count);
        Assert.Equal("Pending", publisher.Events[0].PreviousStatus);
        Assert.Equal("Processing", publisher.Events[0].NewStatus);
        Assert.Equal("Processing", publisher.Events[1].PreviousStatus);
        Assert.Equal("Failed", publisher.Events[1].NewStatus);
        Assert.Contains("max 100", publisher.Events[1].Note, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData("Sản phẩm Fail Test")]
    [InlineData("Laptop OutOfStock Edition")]
    [InlineData("Điện thoại Hết Hàng")]
    public async Task ProcessOrderAsync_OutOfStockKeywords_TransitionsToFailed(string productName)
    {
        await using var db = CreateInMemoryDb();
        var order = CreatePendingOrder(
            customerName: "Võ Thị Lan",
            items:
            [
                new OrderItem { Id = Guid.NewGuid(), ProductName = productName, Quantity = 1, UnitPrice = 500_000m }
            ]);
        db.Orders.Add(order);
        await db.SaveChangesAsync();

        var publisher = new RecordingStatusEventPublisher();
        var processor = CreateProcessor(db, publisher);

        var handled = await processor.ProcessOrderAsync(
            new ProcessOrderMessage(order.Id, order.CustomerName, order.CreatedAt));

        Assert.True(handled);

        var updated = await db.Orders.SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatus.Failed, updated.Status);
        Assert.Contains("out of stock", updated.StatusNote, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(2, publisher.Events.Count);
        Assert.Equal("Processing", publisher.Events[0].NewStatus);
        Assert.Equal("Failed", publisher.Events[1].NewStatus);
    }

    [Fact]
    public async Task ProcessOrderAsync_EmptyItems_TransitionsToFailed()
    {
        await using var db = CreateInMemoryDb();
        var order = CreatePendingOrder(customerName: "Empty Cart", items: []);
        db.Orders.Add(order);
        await db.SaveChangesAsync();

        var publisher = new RecordingStatusEventPublisher();
        var processor = CreateProcessor(db, publisher);

        var handled = await processor.ProcessOrderAsync(
            new ProcessOrderMessage(order.Id, order.CustomerName, order.CreatedAt));

        Assert.True(handled);
        var updated = await db.Orders.SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatus.Failed, updated.Status);
        Assert.Contains("no items", updated.StatusNote, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(2, publisher.Events.Count);
    }

    [Fact]
    public async Task ProcessOrderAsync_MissingOrAlreadyFinalizedOrder_SkipsWithoutEmittingEvents()
    {
        await using var db = CreateInMemoryDb();
        var completedOrder = CreatePendingOrder(
            customerName: "Already Done",
            items: [new OrderItem { Id = Guid.NewGuid(), ProductName = "Mouse", Quantity = 1, UnitPrice = 200_000m }]);
        completedOrder.Status = OrderStatus.Completed;
        completedOrder.StatusNote = "Done earlier";
        db.Orders.Add(completedOrder);
        await db.SaveChangesAsync();

        var publisher = new RecordingStatusEventPublisher();
        var processor = CreateProcessor(db, publisher);

        var missingHandled = await processor.ProcessOrderAsync(
            new ProcessOrderMessage(Guid.NewGuid(), "Ghost", DateTime.UtcNow));
        var finalizedHandled = await processor.ProcessOrderAsync(
            new ProcessOrderMessage(completedOrder.Id, completedOrder.CustomerName, completedOrder.CreatedAt));

        Assert.True(missingHandled);
        Assert.True(finalizedHandled);
        Assert.Empty(publisher.Events);
    }

    [Fact]
    public async Task ProcessOrderAsync_CatalogProductInStock_DeductsStockAndRecordsHistoryAndWorkerId()
    {
        await using var db = CreateInMemoryDb();
        var product = new Product
        {
            Id = Guid.NewGuid(),
            Sku = "LAP-TEST",
            Name = "Laptop Dell XPS 15",
            UnitPrice = 32_000_000m,
            StockQuantity = 10,
            UpdatedAt = DateTime.UtcNow
        };
        db.Products.Add(product);

        var order = CreatePendingOrder(
            customerName: "Catalog Buyer",
            items: [new OrderItem { Id = Guid.NewGuid(), ProductName = "Laptop Dell XPS 15", Quantity = 3, UnitPrice = 32_000_000m }]);
        order.CorrelationId = "trace-cat-01";
        db.Orders.Add(order);
        await db.SaveChangesAsync();

        var publisher = new RecordingStatusEventPublisher();
        var processor = CreateProcessor(db, publisher, workerId: "worker-alpha");

        var handled = await processor.ProcessOrderAsync(
            new ProcessOrderMessage(order.Id, order.CustomerName, order.CreatedAt, order.CorrelationId));

        Assert.True(handled);

        var updatedOrder = await db.Orders.Include(o => o.StatusHistory).SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatus.Completed, updatedOrder.Status);
        Assert.Equal("worker-alpha", updatedOrder.ProcessedByWorker);
        Assert.NotNull(updatedOrder.ProcessingDurationMs);
        Assert.Equal(2, updatedOrder.StatusHistory.Count);

        var updatedProduct = await db.Products.SingleAsync(p => p.Id == product.Id);
        Assert.Equal(7, updatedProduct.StockQuantity);

        Assert.Equal(2, publisher.Events.Count);
        Assert.All(publisher.Events, e =>
        {
            Assert.Equal("worker-alpha", e.WorkerId);
            Assert.Equal("trace-cat-01", e.CorrelationId);
        });
    }

    [Fact]
    public async Task ProcessOrderAsync_CatalogProductOutOfStock_FailsWithoutNegativeStock()
    {
        await using var db = CreateInMemoryDb();
        var product = new Product
        {
            Id = Guid.NewGuid(),
            Sku = "GPU-TEST",
            Name = "RTX 5090 Limited",
            UnitPrice = 65_000_000m,
            StockQuantity = 2,
            UpdatedAt = DateTime.UtcNow
        };
        db.Products.Add(product);

        var order = CreatePendingOrder(
            customerName: "Shortage Buyer",
            items: [new OrderItem { Id = Guid.NewGuid(), ProductName = "RTX 5090 Limited", Quantity = 5, UnitPrice = 65_000_000m }]);
        db.Orders.Add(order);
        await db.SaveChangesAsync();

        var publisher = new RecordingStatusEventPublisher();
        var processor = CreateProcessor(db, publisher, workerId: "worker-beta");

        var handled = await processor.ProcessOrderAsync(
            new ProcessOrderMessage(order.Id, order.CustomerName, order.CreatedAt));

        Assert.True(handled);
        var updatedOrder = await db.Orders.SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatus.Failed, updatedOrder.Status);
        Assert.Contains("Insufficient catalog inventory", updatedOrder.StatusNote, StringComparison.OrdinalIgnoreCase);

        var unchangedProduct = await db.Products.SingleAsync(p => p.Id == product.Id);
        Assert.Equal(2, unchangedProduct.StockQuantity);
    }

    [Fact]
    public async Task ProcessOrderAsync_SimulatedPaymentFailureAfterReservation_CompensatesCatalogStock()
    {
        await using var db = CreateInMemoryDb();
        var product = new Product
        {
            Id = Guid.NewGuid(),
            Sku = "MON-TEST",
            Name = "Màn hình LG 4K",
            UnitPrice = 11_500_000m,
            StockQuantity = 8,
            UpdatedAt = DateTime.UtcNow
        };
        db.Products.Add(product);

        var order = CreatePendingOrder(
            customerName: "Saga Compensation Buyer",
            items: [new OrderItem { Id = Guid.NewGuid(), ProductName = "Màn hình LG 4K", Quantity = 3, UnitPrice = 11_500_000m }]);
        db.Orders.Add(order);
        await db.SaveChangesAsync();

        var publisher = new RecordingStatusEventPublisher();
        var processor = CreateProcessor(db, publisher, simulatedFailureRate: 1.0, workerId: "worker-saga");

        var handled = await processor.ProcessOrderAsync(
            new ProcessOrderMessage(order.Id, order.CustomerName, order.CreatedAt));

        Assert.True(handled);
        var updatedOrder = await db.Orders.SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatus.Failed, updatedOrder.Status);
        Assert.Contains("compensated", updatedOrder.StatusNote, StringComparison.OrdinalIgnoreCase);

        // Stock must be restored back to 8 after Saga compensation
        var compensatedProduct = await db.Products.SingleAsync(p => p.Id == product.Id);
        Assert.Equal(8, compensatedProduct.StockQuantity);
    }

    [Fact]
    public async Task ProcessOrderAsync_MissingCorrelationId_BackfillsFromMessage_AndPreservesExistingCorrelationId()
    {
        await using var db = CreateInMemoryDb();
        var missingCorrOrder = CreatePendingOrder(
            customerName: "Backfill Correlation",
            items: [new OrderItem { Id = Guid.NewGuid(), ProductName = "USB-C Cable", Quantity = 1, UnitPrice = 200_000m }]);
        missingCorrOrder.CorrelationId = null;

        var existingCorrOrder = CreatePendingOrder(
            customerName: "Preserve Correlation",
            items: [new OrderItem { Id = Guid.NewGuid(), ProductName = "Webcam HD", Quantity = 1, UnitPrice = 1_200_000m }]);
        existingCorrOrder.CorrelationId = "original-trace-001";

        db.Orders.AddRange(missingCorrOrder, existingCorrOrder);
        await db.SaveChangesAsync();

        var publisher = new RecordingStatusEventPublisher();
        var processor = CreateProcessor(db, publisher, workerId: "worker-corr");

        await processor.ProcessOrderAsync(new ProcessOrderMessage(
            missingCorrOrder.Id,
            missingCorrOrder.CustomerName,
            missingCorrOrder.CreatedAt,
            CorrelationId: "backfilled-trace-999"));

        await processor.ProcessOrderAsync(new ProcessOrderMessage(
            existingCorrOrder.Id,
            existingCorrOrder.CustomerName,
            existingCorrOrder.CreatedAt,
            CorrelationId: "different-trace-777"));

        var reloadedMissing = await db.Orders.AsNoTracking().SingleAsync(o => o.Id == missingCorrOrder.Id);
        Assert.Equal(OrderStatus.Completed, reloadedMissing.Status);
        Assert.Equal("backfilled-trace-999", reloadedMissing.CorrelationId);

        var reloadedExisting = await db.Orders.AsNoTracking().SingleAsync(o => o.Id == existingCorrOrder.Id);
        Assert.Equal(OrderStatus.Completed, reloadedExisting.Status);
        Assert.Equal("original-trace-001", reloadedExisting.CorrelationId);

        var missingOrderEvents = publisher.Events.Where(e => e.OrderId == missingCorrOrder.Id).ToList();
        Assert.Equal(2, missingOrderEvents.Count);
        Assert.All(missingOrderEvents, e => Assert.Equal("backfilled-trace-999", e.CorrelationId));
    }

    [Fact]
    public async Task ProcessOrderAsync_PersistenceFailsAfterStockReservation_CompensatesCatalogStock()
    {
        var dbOptions = new DbContextOptionsBuilder<OrderDbContext>()
            .UseInMemoryDatabase($"OrderWorkerTests_Fault_{Guid.NewGuid():N}")
            .Options;

        await using var db = new FaultInjectingOrderDbContext(dbOptions);
        var product = new Product
        {
            Id = Guid.NewGuid(),
            Sku = "COMP-TEST",
            Name = "Tai nghe Sony WH-1000XM5",
            UnitPrice = 7_900_000m,
            StockQuantity = 10,
            UpdatedAt = DateTime.UtcNow
        };
        db.Products.Add(product);

        var order = CreatePendingOrder(
            customerName: "Persistence Fault Buyer",
            items: [new OrderItem { Id = Guid.NewGuid(), ProductName = "Tai nghe Sony WH-1000XM5", Quantity = 4, UnitPrice = 7_900_000m }]);
        db.Orders.Add(order);
        await db.SaveChangesAsync();

        db.FailNextCompletedSave = true;

        var publisher = new RecordingStatusEventPublisher();
        var processor = CreateProcessor(db, publisher, workerId: "worker-fault");

        await Assert.ThrowsAsync<DbUpdateException>(() => processor.ProcessOrderAsync(
            new ProcessOrderMessage(order.Id, order.CustomerName, order.CreatedAt)));

        var compensatedProduct = await db.Products.SingleAsync(p => p.Id == product.Id);
        Assert.Equal(10, compensatedProduct.StockQuantity);
    }

    [Fact]
    public async Task ProcessOrderAsync_PublishStatusChangedThrowsAfterCommit_KeepsOrderFinalizedInDatabase()
    {
        await using var db = CreateInMemoryDb();
        var order = CreatePendingOrder(
            customerName: "Resilient Publisher Buyer",
            items: [new OrderItem { Id = Guid.NewGuid(), ProductName = "Bàn phím Keychron", Quantity = 1, UnitPrice = 2_150_000m }]);
        db.Orders.Add(order);
        await db.SaveChangesAsync();

        var publisher = new ThrowingOnFinalPublishEventPublisher();
        var processor = CreateProcessor(db, publisher, workerId: "worker-resilient");

        var handled = await processor.ProcessOrderAsync(
            new ProcessOrderMessage(order.Id, order.CustomerName, order.CreatedAt, "trace-resilient"));

        Assert.True(handled);

        var finalizedOrder = await db.Orders
            .AsNoTracking()
            .Include(o => o.StatusHistory)
            .SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatus.Completed, finalizedOrder.Status);
        Assert.NotNull(finalizedOrder.ProcessingDurationMs);
        Assert.Contains(finalizedOrder.StatusHistory, h => h.NewStatus == nameof(OrderStatus.Completed));
    }

    private sealed class FaultInjectingOrderDbContext : OrderDbContext
    {
        public bool FailNextCompletedSave { get; set; }

        public FaultInjectingOrderDbContext(DbContextOptions<OrderDbContext> options) : base(options)
        {
        }

        public override Task<int> SaveChangesAsync(CancellationToken cancellationToken = default)
        {
            if (FailNextCompletedSave &&
                ChangeTracker.Entries<Order>().Any(e => e.Entity.Status == OrderStatus.Completed))
            {
                FailNextCompletedSave = false;
                throw new DbUpdateException("Simulated database failure during final order persistence.");
            }

            return base.SaveChangesAsync(cancellationToken);
        }
    }

    private sealed class ThrowingOnFinalPublishEventPublisher : IOrderStatusEventPublisher
    {
        public void PublishStatusChanged(OrderStatusChangedEvent statusEvent)
        {
            if (statusEvent.NewStatus is nameof(OrderStatus.Completed) or nameof(OrderStatus.Failed))
            {
                throw new InvalidOperationException("Simulated RabbitMQ channel failure after DB commit.");
            }
        }
    }

    private static OrderDbContext CreateInMemoryDb()
    {
        var options = new DbContextOptionsBuilder<OrderDbContext>()
            .UseInMemoryDatabase($"OrderWorkerTests_{Guid.NewGuid():N}")
            .Options;
        return new OrderDbContext(options);
    }

    private static Order CreatePendingOrder(string customerName, List<OrderItem> items)
    {
        var orderId = Guid.NewGuid();
        foreach (var item in items)
        {
            item.OrderId = orderId;
        }

        return new Order
        {
            Id = orderId,
            CustomerName = customerName,
            CustomerEmail = "customer@example.com",
            Status = OrderStatus.Pending,
            StatusNote = "Order created",
            TotalAmount = items.Sum(i => i.Quantity * i.UnitPrice),
            CreatedAt = DateTime.UtcNow,
            UpdatedAt = DateTime.UtcNow,
            Items = items
        };
    }

    private static OrderProcessor CreateProcessor(
        OrderDbContext db,
        IOrderStatusEventPublisher publisher,
        double simulatedFailureRate = 0.0,
        string? workerId = null)
    {
        var options = Options.Create(new WorkerOptions
        {
            ProcessingDelayMs = 0,
            SimulatedFailureRate = simulatedFailureRate,
            WorkerId = workerId
        });

        return new OrderProcessor(db, publisher, options, NullLogger<OrderProcessor>.Instance);
    }

    private sealed class RecordingStatusEventPublisher : IOrderStatusEventPublisher
    {
        public List<OrderStatusChangedEvent> Events { get; } = [];

        public void PublishStatusChanged(OrderStatusChangedEvent statusEvent)
        {
            Events.Add(statusEvent);
        }
    }
}
