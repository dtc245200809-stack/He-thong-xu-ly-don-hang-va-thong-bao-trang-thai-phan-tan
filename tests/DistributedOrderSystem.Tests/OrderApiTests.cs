extern alias OrderApiApp;

using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging.Abstractions;
using Shared.Contracts;
using Shared.Data;
using Shared.Entities;
using Xunit;
using IOrderMessagePublisher = OrderApiApp::OrderApi.Messaging.IOrderMessagePublisher;
using IDeadLetterService = OrderApiApp::OrderApi.Messaging.IDeadLetterService;
using OutboxRelayService = OrderApiApp::OrderApi.Messaging.OutboxRelayService;
using OrderApiProgram = OrderApiApp::Program;

namespace DistributedOrderSystem.Tests;

public class OrderApiTests
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    [Fact]
    public async Task GetHealth_ReturnsHealthyWithConnectedDatabase()
    {
        await using var factory = new OrderApiTestFactory();
        using var client = factory.CreateClient();

        var response = await client.GetAsync("/health");

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        Assert.Equal("OrderApi", doc.RootElement.GetProperty("service").GetString());
        Assert.Equal("Healthy", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal("Connected", doc.RootElement.GetProperty("database").GetString());
    }

    [Fact]
    public async Task CreateOrder_ValidRequest_PersistsOrderAndPublishesRabbitMqMessages()
    {
        await using var factory = new OrderApiTestFactory();
        using var client = factory.CreateClient();

        var request = new CreateOrderRequest(
            CustomerName: "  Nguyễn Văn A  ",
            CustomerEmail: "  vana@example.com  ",
            Items:
            [
                new CreateOrderItemRequest("  Laptop Gaming  ", 2, 15_000_000m),
                new CreateOrderItemRequest("Chuột không dây", 1, 500_000m)
            ]);

        var response = await client.PostAsJsonAsync("/orders", request);

        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        var created = await response.Content.ReadFromJsonAsync<OrderResponse>(JsonOptions);
        Assert.NotNull(created);
        Assert.NotEqual(Guid.Empty, created.Id);
        Assert.Equal("Nguyễn Văn A", created.CustomerName);
        Assert.Equal("vana@example.com", created.CustomerEmail);
        Assert.Equal("Pending", created.Status);
        Assert.Null(created.FailureReason);
        Assert.Equal(30_500_000m, created.TotalAmount);
        Assert.Equal(2, created.Items.Count);
        Assert.Contains(created.Items, i => i.ProductName == "Laptop Gaming" && i.Subtotal == 30_000_000m);

        Assert.NotNull(response.Headers.Location);
        Assert.Contains(created.Id.ToString(), response.Headers.Location!.ToString(), StringComparison.OrdinalIgnoreCase);

        var statusEvent = Assert.Single(factory.Publisher.PublishedStatusEvents);
        Assert.Equal(created.Id, statusEvent.OrderId);
        Assert.Equal("None", statusEvent.PreviousStatus);
        Assert.Equal("Pending", statusEvent.NewStatus);
        Assert.Equal(30_500_000m, statusEvent.TotalAmount);

        var processMessage = Assert.Single(factory.Publisher.PublishedProcessMessages);
        Assert.Equal(created.Id, processMessage.OrderId);
        Assert.Equal("Nguyễn Văn A", processMessage.CustomerName);

        var fetched = await client.GetFromJsonAsync<OrderResponse>($"/orders/{created.Id}", JsonOptions);
        Assert.NotNull(fetched);
        Assert.Equal(created.Id, fetched.Id);
        Assert.Equal("Pending", fetched.Status);
        Assert.Equal(2, fetched.Items.Count);
    }

    [Theory]
    [InlineData("", "Laptop", 1, 100000)]
    [InlineData("   ", "Laptop", 1, 100000)]
    [InlineData("Khách hàng", "", 1, 100000)]
    [InlineData("Khách hàng", "Laptop", 0, 100000)]
    [InlineData("Khách hàng", "Laptop", -2, 100000)]
    [InlineData("Khách hàng", "Laptop", 1, 0)]
    [InlineData("Khách hàng", "Laptop", 1, -50)]
    public async Task CreateOrder_InvalidFields_ReturnsBadRequestAndDoesNotPublish(
        string customerName,
        string productName,
        int quantity,
        decimal unitPrice)
    {
        await using var factory = new OrderApiTestFactory();
        using var client = factory.CreateClient();

        var request = new CreateOrderRequest(
            CustomerName: customerName,
            CustomerEmail: "user@example.com",
            Items: [new CreateOrderItemRequest(productName, quantity, unitPrice)]);

        var response = await client.PostAsJsonAsync("/orders", request);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Empty(factory.Publisher.PublishedStatusEvents);
        Assert.Empty(factory.Publisher.PublishedProcessMessages);
    }

    [Fact]
    public async Task CreateOrder_EmptyItems_ReturnsBadRequest()
    {
        await using var factory = new OrderApiTestFactory();
        using var client = factory.CreateClient();

        var request = new CreateOrderRequest(
            CustomerName: "Trần Thị B",
            CustomerEmail: "b@example.com",
            Items: []);

        var response = await client.PostAsJsonAsync("/orders", request);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Empty(factory.Publisher.PublishedProcessMessages);
    }

    [Fact]
    public async Task CreateOrder_WhenBrokerThrows_Returns503AndMarksOrderFailed()
    {
        await using var factory = new OrderApiTestFactory();
        factory.Publisher.ExceptionToThrow = new InvalidOperationException("Broker unreachable");
        using var client = factory.CreateClient();

        var request = new CreateOrderRequest(
            CustomerName: "Lê Văn C",
            CustomerEmail: "c@example.com",
            Items: [new CreateOrderItemRequest("Bàn phím cơ", 1, 1_500_000m)]);

        var response = await client.PostAsJsonAsync("/orders", request);

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        var orderId = doc.RootElement.GetProperty("orderId").GetGuid();
        Assert.Equal("Failed", doc.RootElement.GetProperty("status").GetString());
        Assert.Contains("Broker unreachable", doc.RootElement.GetProperty("failureReason").GetString());

        var stored = await client.GetFromJsonAsync<OrderResponse>($"/orders/{orderId}", JsonOptions);
        Assert.NotNull(stored);
        Assert.Equal("Failed", stored.Status);
        Assert.NotNull(stored.FailureReason);
        Assert.Contains("Broker unreachable", stored.FailureReason);
    }

    [Fact]
    public async Task GetOrders_SupportsStatusAndCustomerFiltering_AndRejectsInvalidStatus()
    {
        await using var factory = new OrderApiTestFactory();
        var baseTime = DateTime.UtcNow.AddMinutes(-10);

        await factory.SeedOrdersAsync(
            new Order
            {
                Id = Guid.NewGuid(),
                CustomerName = "Alice Nguyen",
                CustomerEmail = "alice@shop.vn",
                Status = OrderStatus.Completed,
                StatusNote = "Completed",
                TotalAmount = 500_000m,
                CreatedAt = baseTime.AddMinutes(1),
                UpdatedAt = baseTime.AddMinutes(1),
                Items = [new OrderItem { ProductName = "USB-C Hub", Quantity = 1, UnitPrice = 500_000m }]
            },
            new Order
            {
                Id = Guid.NewGuid(),
                CustomerName = "Bob Tran",
                CustomerEmail = "bob@corp.com",
                Status = OrderStatus.Failed,
                StatusNote = "Insufficient inventory",
                TotalAmount = 2_000_000m,
                CreatedAt = baseTime.AddMinutes(2),
                UpdatedAt = baseTime.AddMinutes(2),
                Items = [new OrderItem { ProductName = "RAM DDR5", Quantity = 150, UnitPrice = 20_000m }]
            },
            new Order
            {
                Id = Guid.NewGuid(),
                CustomerName = "Alice Le",
                CustomerEmail = "le@corp.com",
                Status = OrderStatus.Pending,
                StatusNote = "Waiting",
                TotalAmount = 300_000m,
                CreatedAt = baseTime.AddMinutes(3),
                UpdatedAt = baseTime.AddMinutes(3),
                Items = [new OrderItem { ProductName = "Tai nghe", Quantity = 1, UnitPrice = 300_000m }]
            });

        using var client = factory.CreateClient();

        // All orders sorted descending by CreatedAt
        var all = await client.GetFromJsonAsync<List<OrderResponse>>("/orders", JsonOptions);
        Assert.NotNull(all);
        Assert.Equal(3, all.Count);
        Assert.Equal("Alice Le", all[0].CustomerName);
        Assert.Equal("Bob Tran", all[1].CustomerName);
        Assert.Equal("Alice Nguyen", all[2].CustomerName);

        // Filter by status (case-insensitive)
        var completed = await client.GetFromJsonAsync<List<OrderResponse>>("/orders?status=completed", JsonOptions);
        Assert.NotNull(completed);
        var completedOrder = Assert.Single(completed);
        Assert.Equal("Alice Nguyen", completedOrder.CustomerName);
        Assert.Null(completedOrder.FailureReason);

        // Filter by customer name
        var aliceOrders = await client.GetFromJsonAsync<List<OrderResponse>>("/orders?customer=ALICE", JsonOptions);
        Assert.NotNull(aliceOrders);
        Assert.Equal(2, aliceOrders.Count);

        // Filter by customer email
        var corpOrders = await client.GetFromJsonAsync<List<OrderResponse>>("/orders?customer=corp.com", JsonOptions);
        Assert.NotNull(corpOrders);
        Assert.Equal(2, corpOrders.Count);

        // Combined status + customer filter
        var bobFailed = await client.GetFromJsonAsync<List<OrderResponse>>("/orders?status=Failed&customer=bob", JsonOptions);
        Assert.NotNull(bobFailed);
        var failedOrder = Assert.Single(bobFailed);
        Assert.Equal("Bob Tran", failedOrder.CustomerName);
        Assert.Equal("Insufficient inventory", failedOrder.FailureReason);

        // Invalid status returns 400
        var invalidStatus = await client.GetAsync("/orders?status=UnknownStatus");
        Assert.Equal(HttpStatusCode.BadRequest, invalidStatus.StatusCode);
    }

    [Fact]
    public async Task GetOrderById_WhenMissing_ReturnsNotFound()
    {
        await using var factory = new OrderApiTestFactory();
        using var client = factory.CreateClient();

        var response = await client.GetAsync($"/orders/{Guid.NewGuid()}");

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
    }

    [Fact]
    public async Task CreateOrder_WithSameIdempotencyKey_ReplaysExistingOrderWithoutDuplication()
    {
        await using var factory = new OrderApiTestFactory();
        using var client = factory.CreateClient();

        var request = new CreateOrderRequest(
            CustomerName: "Idempotent User",
            CustomerEmail: "idem@example.com",
            Items: [new CreateOrderItemRequest("Laptop Dell XPS 15", 1, 32_000_000m)]);

        using var req1 = new HttpRequestMessage(HttpMethod.Post, "/orders")
        {
            Content = JsonContent.Create(request)
        };
        req1.Headers.Add("Idempotency-Key", "key-abc-123");
        req1.Headers.Add("X-Correlation-ID", "trace-xyz-001");

        var res1 = await client.SendAsync(req1);
        Assert.Equal(HttpStatusCode.Created, res1.StatusCode);
        var order1 = await res1.Content.ReadFromJsonAsync<OrderResponse>(JsonOptions);
        Assert.NotNull(order1);
        Assert.Equal("trace-xyz-001", order1.CorrelationId);

        using var req2 = new HttpRequestMessage(HttpMethod.Post, "/orders")
        {
            Content = JsonContent.Create(request)
        };
        req2.Headers.Add("Idempotency-Key", "key-abc-123");

        var res2 = await client.SendAsync(req2);
        Assert.Equal(HttpStatusCode.OK, res2.StatusCode);
        Assert.True(res2.Headers.TryGetValues("X-Idempotent-Replay", out var replayVals));
        Assert.Contains("true", replayVals);

        var order2 = await res2.Content.ReadFromJsonAsync<OrderResponse>(JsonOptions);
        Assert.NotNull(order2);
        Assert.Equal(order1.Id, order2.Id);
        Assert.Single(factory.Publisher.PublishedProcessMessages);
    }

    [Fact]
    public async Task CancelAndRetryOrder_TransitionsCorrectlyAndRejectsInvalidStates()
    {
        await using var factory = new OrderApiTestFactory();
        using var client = factory.CreateClient();

        var createRes = await client.PostAsJsonAsync("/orders", new CreateOrderRequest(
            CustomerName: "Cancel Test",
            CustomerEmail: null,
            Items: [new CreateOrderItemRequest("Chuột không dây", 1, 500_000m)]));
        var created = await createRes.Content.ReadFromJsonAsync<OrderResponse>(JsonOptions);
        Assert.NotNull(created);

        // Cancel pending order -> 200 Cancelled
        var cancelRes = await client.PostAsync($"/orders/{created.Id}/cancel", null);
        Assert.Equal(HttpStatusCode.OK, cancelRes.StatusCode);
        var cancelled = await cancelRes.Content.ReadFromJsonAsync<OrderResponse>(JsonOptions);
        Assert.NotNull(cancelled);
        Assert.Equal("Cancelled", cancelled.Status);
        Assert.NotNull(cancelled.StatusHistory);
        Assert.Equal(2, cancelled.StatusHistory.Count);

        // Cancel again -> 409 Conflict
        var secondCancel = await client.PostAsync($"/orders/{created.Id}/cancel", null);
        Assert.Equal(HttpStatusCode.Conflict, secondCancel.StatusCode);

        // Retry cancelled order -> 200 Pending
        var retryRes = await client.PostAsync($"/orders/{created.Id}/retry", null);
        Assert.Equal(HttpStatusCode.OK, retryRes.StatusCode);
        var retried = await retryRes.Content.ReadFromJsonAsync<OrderResponse>(JsonOptions);
        Assert.NotNull(retried);
        Assert.Equal("Pending", retried.Status);
        Assert.Equal(2, factory.Publisher.PublishedProcessMessages.Count);
    }

    [Fact]
    public async Task CreateBatchOrders_GetMetrics_AndProductsRestock_WorkCorrectly()
    {
        await using var factory = new OrderApiTestFactory();
        using var client = factory.CreateClient();

        var batchRes = await client.PostAsJsonAsync("/orders/batch", new BatchCreateOrderRequest(
        [
            new CreateOrderRequest("Batch 1", null, [new CreateOrderItemRequest("Item A", 1, 100_000m)]),
            new CreateOrderRequest("Batch 2", null, [new CreateOrderItemRequest("Item B", 2, 200_000m)])
        ]));
        Assert.Equal(HttpStatusCode.Created, batchRes.StatusCode);
        var batchOrders = await batchRes.Content.ReadFromJsonAsync<List<OrderResponse>>(JsonOptions);
        Assert.NotNull(batchOrders);
        Assert.Equal(2, batchOrders.Count);

        var pagedRes = await client.GetAsync("/orders?page=1&pageSize=1");
        Assert.Equal(HttpStatusCode.OK, pagedRes.StatusCode);
        Assert.True(pagedRes.Headers.TryGetValues("X-Total-Count", out var totalVals));
        Assert.Equal("2", Assert.Single(totalVals));
        var pageItems = await pagedRes.Content.ReadFromJsonAsync<List<OrderResponse>>(JsonOptions);
        Assert.NotNull(pageItems);
        Assert.Single(pageItems);

        var metrics = await client.GetFromJsonAsync<OrderMetricsResponse>("/orders/metrics", JsonOptions);
        Assert.NotNull(metrics);
        Assert.Equal(2, metrics.TotalOrders);
        Assert.Equal(2, metrics.PendingCount);

        var products = await client.GetFromJsonAsync<List<ProductResponse>>("/products", JsonOptions);
        Assert.NotNull(products);
        Assert.NotEmpty(products);
        var target = products[0];
        var restockRes = await client.PostAsJsonAsync($"/products/{target.Id}/restock", new RestockProductRequest(5));
        Assert.Equal(HttpStatusCode.OK, restockRes.StatusCode);
        var updatedProduct = await restockRes.Content.ReadFromJsonAsync<ProductResponse>(JsonOptions);
        Assert.NotNull(updatedProduct);
        Assert.Equal(target.StockQuantity + 5, updatedProduct.StockQuantity);
    }

    [Fact]
    public async Task OutboxRelayService_DispatchesOnlyStaleMessages_AndTracksRetriesOnFailure()
    {
        await using var factory = new OrderApiTestFactory();
        var staleId = Guid.NewGuid();
        var freshId = Guid.NewGuid();
        var now = DateTime.UtcNow;

        using (var scope = factory.Services.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
            db.OutboxMessages.AddRange(
                new OutboxMessage
                {
                    Id = staleId,
                    MessageType = nameof(ProcessOrderMessage),
                    Exchange = string.Empty,
                    RoutingKey = "order.process.queue",
                    PayloadJson = JsonSerializer.Serialize(
                        new ProcessOrderMessage(Guid.NewGuid(), "Stale Customer", now.AddSeconds(-15), "trace-stale"),
                        JsonOptions),
                    CorrelationId = "trace-stale",
                    CreatedAt = now.AddSeconds(-15)
                },
                new OutboxMessage
                {
                    Id = freshId,
                    MessageType = nameof(ProcessOrderMessage),
                    Exchange = string.Empty,
                    RoutingKey = "order.process.queue",
                    PayloadJson = JsonSerializer.Serialize(
                        new ProcessOrderMessage(Guid.NewGuid(), "Fresh Customer", now, "trace-fresh"),
                        JsonOptions),
                    CorrelationId = "trace-fresh",
                    CreatedAt = now
                });
            await db.SaveChangesAsync();
        }

        var relay = new OutboxRelayService(
            factory.Services.GetRequiredService<IServiceScopeFactory>(),
            factory.Publisher,
            NullLogger<OutboxRelayService>.Instance);

        var dispatched = await relay.DispatchPendingAsync();
        Assert.Equal(1, dispatched);
        var sentMsg = Assert.Single(factory.Publisher.PublishedProcessMessages);
        Assert.Equal("Stale Customer", sentMsg.CustomerName);

        using (var verifyScope = factory.Services.CreateScope())
        {
            var db = verifyScope.ServiceProvider.GetRequiredService<OrderDbContext>();
            var staleRow = await db.OutboxMessages.SingleAsync(m => m.Id == staleId);
            var freshRow = await db.OutboxMessages.SingleAsync(m => m.Id == freshId);
            Assert.NotNull(staleRow.ProcessedAt);
            Assert.Null(freshRow.ProcessedAt);

            // Age the fresh row and simulate a broker failure -> RetryCount increments
            freshRow.CreatedAt = DateTime.UtcNow.AddSeconds(-20);
            await db.SaveChangesAsync();
        }

        factory.Publisher.ExceptionToThrow = new InvalidOperationException("Transient broker failure");
        var failedDispatch = await relay.DispatchPendingAsync();
        Assert.Equal(0, failedDispatch);

        using (var retryScope = factory.Services.CreateScope())
        {
            var db = retryScope.ServiceProvider.GetRequiredService<OrderDbContext>();
            var failedRow = await db.OutboxMessages.SingleAsync(m => m.Id == freshId);
            Assert.Null(failedRow.ProcessedAt);
            Assert.Equal(1, failedRow.RetryCount);
            Assert.Contains("Transient broker failure", failedRow.LastError);
        }
    }

    private sealed class OrderApiTestFactory : WebApplicationFactory<OrderApiProgram>
    {
        private readonly string _databaseName = $"OrderApiTests_{Guid.NewGuid():N}";

        public FakeOrderMessagePublisher Publisher { get; } = new();

        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment("Development");
            builder.ConfigureServices(services =>
            {
                var dbDescriptors = services
                    .Where(d =>
                        d.ServiceType == typeof(DbContextOptions<OrderDbContext>) ||
                        d.ServiceType == typeof(DbContextOptions) ||
                        d.ServiceType == typeof(OrderDbContext) ||
                        (d.ServiceType.IsGenericType &&
                         d.ServiceType.GenericTypeArguments.Contains(typeof(OrderDbContext))))
                    .ToList();

                foreach (var descriptor in dbDescriptors)
                {
                    services.Remove(descriptor);
                }

                services.AddDbContext<OrderDbContext>(options =>
                    options.UseInMemoryDatabase(_databaseName));

                services.RemoveAll<IOrderMessagePublisher>();
                services.AddSingleton<IOrderMessagePublisher>(Publisher);
                services.RemoveAll<IDeadLetterService>();
                services.AddSingleton<IDeadLetterService, FakeDeadLetterService>();
            });
        }

        public async Task SeedOrdersAsync(params Order[] orders)
        {
            using var scope = Services.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
            db.Orders.AddRange(orders);
            await db.SaveChangesAsync();
        }
    }

    private sealed class FakeOrderMessagePublisher : IOrderMessagePublisher
    {
        public ConcurrentQueue<ProcessOrderMessage> PublishedProcessMessages { get; } = new();
        public ConcurrentQueue<OrderStatusChangedEvent> PublishedStatusEvents { get; } = new();
        public Exception? ExceptionToThrow { get; set; }

        public void PublishOrderToProcess(ProcessOrderMessage message)
        {
            if (ExceptionToThrow is not null)
            {
                throw ExceptionToThrow;
            }

            PublishedProcessMessages.Enqueue(message);
        }

        public void PublishStatusChanged(OrderStatusChangedEvent statusEvent)
        {
            if (ExceptionToThrow is not null)
            {
                throw ExceptionToThrow;
            }

            PublishedStatusEvents.Enqueue(statusEvent);
        }
    }

    private sealed class FakeDeadLetterService : IDeadLetterService
    {
        public Task<List<DeadLetterMessageInfo>> PeekDeadLettersAsync(int maxCount = 20, CancellationToken cancellationToken = default)
            => Task.FromResult(new List<DeadLetterMessageInfo>());

        public Task<int> ReplayDeadLettersAsync(CancellationToken cancellationToken = default)
            => Task.FromResult(0);

        public Task PublishPoisonTestAsync(CancellationToken cancellationToken = default)
            => Task.CompletedTask;
    }
}
