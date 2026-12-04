extern alias OrderApiApp;

using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Shared.Contracts;
using Shared.Data;
using Shared.Entities;
using Xunit;
using IJwtTokenService = OrderApiApp::OrderApi.Security.IJwtTokenService;
using JwtOptions = OrderApiApp::OrderApi.Security.JwtOptions;
using JwtTokenService = OrderApiApp::OrderApi.Security.JwtTokenService;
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

    [Fact]
    public async Task OrdersEndpoints_WithoutToken_ReturnUnauthorized()
    {
        await using var factory = new OrderApiTestFactory();
        using var anonClient = factory.CreateAnonymousClient();

        var getResp = await anonClient.GetAsync("/orders");
        var postResp = await anonClient.PostAsJsonAsync("/orders", new CreateOrderRequest(
            "Anonymous",
            null,
            [new CreateOrderItemRequest("Laptop Dell XPS 15", 1, 32_000_000m)]));

        Assert.Equal(HttpStatusCode.Unauthorized, getResp.StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, postResp.StatusCode);
    }

    [Fact]
    public async Task RegisterAndLogin_CustomerFlow_AndRoleBasedAccessControl()
    {
        await using var factory = new OrderApiTestFactory();
        using var anonClient = factory.CreateAnonymousClient();

        var registerResp = await anonClient.PostAsJsonAsync("/auth/register", new RegisterRequest(
            Username: "customer_one",
            Email: "c1@example.com",
            FullName: "Khách Hàng Một",
            Password: "Password123!"));

        Assert.Equal(HttpStatusCode.Created, registerResp.StatusCode);
        var registered = await registerResp.Content.ReadFromJsonAsync<AuthResponse>(JsonOptions);
        Assert.NotNull(registered);
        Assert.Equal("Customer", registered.User.Role);
        Assert.False(string.IsNullOrWhiteSpace(registered.Token));

        var loginResp = await anonClient.PostAsJsonAsync("/auth/login", new LoginRequest(
            UsernameOrEmail: "customer_one",
            Password: "Password123!"));
        Assert.Equal(HttpStatusCode.OK, loginResp.StatusCode);

        using var customerClient = factory.CreateClientForToken(registered.Token);

        var createResp = await customerClient.PostAsJsonAsync("/orders", new CreateOrderRequest(
            "Khách Hàng Một",
            "c1@example.com",
            [new CreateOrderItemRequest("Chuột Logitech MX Master 3S", 1, 2_450_000m)]));
        Assert.Equal(HttpStatusCode.Created, createResp.StatusCode);
        var myOrder = await createResp.Content.ReadFromJsonAsync<OrderResponse>(JsonOptions);
        Assert.NotNull(myOrder);

        // Customer cannot access Admin-only DLQ, Users, or Restock endpoints
        var dlqResp = await customerClient.GetAsync("/dlq");
        var usersResp = await customerClient.GetAsync("/auth/users");
        var products = await customerClient.GetFromJsonAsync<List<ProductResponse>>("/products", JsonOptions);
        Assert.NotNull(products);
        var restockResp = await customerClient.PostAsJsonAsync(
            $"/products/{products[0].Id}/restock",
            new RestockProductRequest(5));

        Assert.Equal(HttpStatusCode.Forbidden, dlqResp.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, usersResp.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, restockResp.StatusCode);

        // Customer cannot access another user's order
        var otherOrder = new Order
        {
            Id = Guid.NewGuid(),
            UserId = Guid.NewGuid(),
            CustomerName = "Other Customer",
            Status = OrderStatus.Pending,
            TotalAmount = 100_000m,
            Items = [new OrderItem { ProductName = "Test", Quantity = 1, UnitPrice = 100_000m }]
        };
        await factory.SeedOrdersAsync(otherOrder);

        var forbiddenGet = await customerClient.GetAsync($"/orders/{otherOrder.Id}");
        Assert.Equal(HttpStatusCode.Forbidden, forbiddenGet.StatusCode);

        var ownList = await customerClient.GetFromJsonAsync<List<OrderResponse>>("/orders", JsonOptions);
        Assert.NotNull(ownList);
        Assert.Single(ownList);
        Assert.Equal(myOrder.Id, ownList[0].Id);
    }

    [Fact]
    public async Task UpdateOrder_PendingOrder_UpdatesItemsAndRejectsNonPending()
    {
        await using var factory = new OrderApiTestFactory();
        using var client = factory.CreateClient();

        var createResp = await client.PostAsJsonAsync("/orders", new CreateOrderRequest(
            "Khách ban đầu",
            "old@example.com",
            [new CreateOrderItemRequest("Bàn phím cơ Keychron K8", 1, 2_150_000m)]));
        Assert.Equal(HttpStatusCode.Created, createResp.StatusCode);
        var created = await createResp.Content.ReadFromJsonAsync<OrderResponse>(JsonOptions);
        Assert.NotNull(created);

        var updateResp = await client.PutAsJsonAsync($"/orders/{created.Id}", new UpdateOrderRequest(
            CustomerName: "Khách đã cập nhật",
            CustomerEmail: "new@example.com",
            Items:
            [
                new CreateOrderItemRequest("Laptop Dell XPS 15", 2, 32_000_000m)
            ]));

        Assert.Equal(HttpStatusCode.OK, updateResp.StatusCode);
        var updated = await updateResp.Content.ReadFromJsonAsync<OrderResponse>(JsonOptions);
        Assert.NotNull(updated);
        Assert.Equal("Khách đã cập nhật", updated.CustomerName);
        Assert.Equal("new@example.com", updated.CustomerEmail);
        Assert.Equal(64_000_000m, updated.TotalAmount);
        Assert.Single(updated.Items);
        Assert.Equal("Laptop Dell XPS 15", updated.Items[0].ProductName);

        // Cancel order -> editing should now return 409 Conflict
        var cancelResp = await client.PostAsync($"/orders/{created.Id}/cancel", null);
        Assert.Equal(HttpStatusCode.OK, cancelResp.StatusCode);

        var conflictUpdate = await client.PutAsJsonAsync($"/orders/{created.Id}", new UpdateOrderRequest(
            CustomerName: "Không thể sửa",
            CustomerEmail: null,
            Items: [new CreateOrderItemRequest("Laptop Dell XPS 15", 1, 32_000_000m)]));
        Assert.Equal(HttpStatusCode.Conflict, conflictUpdate.StatusCode);
    }

    [Fact]
    public async Task DeleteOrder_NonProcessingDeletesAndRejectsProcessingOrder()
    {
        await using var factory = new OrderApiTestFactory();
        using var client = factory.CreateClient();

        var pendingResp = await client.PostAsJsonAsync("/orders", new CreateOrderRequest(
            "Khách xóa đơn",
            null,
            [new CreateOrderItemRequest("Chuột Logitech MX Master 3S", 1, 2_450_000m)]));
        var created = await pendingResp.Content.ReadFromJsonAsync<OrderResponse>(JsonOptions);
        Assert.NotNull(created);

        var delResp = await client.DeleteAsync($"/orders/{created.Id}");
        Assert.Equal(HttpStatusCode.OK, delResp.StatusCode);

        var getDeleted = await client.GetAsync($"/orders/{created.Id}");
        Assert.Equal(HttpStatusCode.NotFound, getDeleted.StatusCode);

        // Processing order cannot be deleted
        var processingOrder = new Order
        {
            Id = Guid.NewGuid(),
            CustomerName = "Đang xử lý",
            Status = OrderStatus.Processing,
            TotalAmount = 500_000m,
            Items = [new OrderItem { ProductName = "Test", Quantity = 1, UnitPrice = 500_000m }]
        };
        await factory.SeedOrdersAsync(processingOrder);

        var conflictDel = await client.DeleteAsync($"/orders/{processingOrder.Id}");
        Assert.Equal(HttpStatusCode.Conflict, conflictDel.StatusCode);
    }

    [Fact]
    public async Task Register_DuplicateUsernameOrEmail_ReturnsConflict_AndInvalidTrimmedFieldsReturnBadRequest()
    {
        await using var factory = new OrderApiTestFactory();
        using var anonClient = factory.CreateAnonymousClient();

        // Register initial user
        var initialResp = await anonClient.PostAsJsonAsync("/auth/register", new RegisterRequest(
            Username: "unique_user",
            Email: "unique.user@example.com",
            FullName: "Unique User",
            Password: "Password123!"));
        Assert.Equal(HttpStatusCode.Created, initialResp.StatusCode);

        // Duplicate username (case-insensitive) -> 409 Conflict
        var dupUsernameResp = await anonClient.PostAsJsonAsync("/auth/register", new RegisterRequest(
            Username: "UNIQUE_USER",
            Email: "other.email@example.com",
            FullName: "Duplicate Username",
            Password: "Password123!"));
        Assert.Equal(HttpStatusCode.Conflict, dupUsernameResp.StatusCode);

        // Duplicate email (case-insensitive) -> 409 Conflict
        var dupEmailResp = await anonClient.PostAsJsonAsync("/auth/register", new RegisterRequest(
            Username: "another_user",
            Email: "UNIQUE.USER@EXAMPLE.COM",
            FullName: "Duplicate Email",
            Password: "Password123!"));
        Assert.Equal(HttpStatusCode.Conflict, dupEmailResp.StatusCode);

        // Whitespace-trimmed short username ("ab " -> "ab", length 2 < 3) -> 400 BadRequest
        var shortTrimmedResp = await anonClient.PostAsJsonAsync("/auth/register", new RegisterRequest(
            Username: "ab ",
            Email: "short@example.com",
            FullName: "Valid Name",
            Password: "Password123!"));
        Assert.Equal(HttpStatusCode.BadRequest, shortTrimmedResp.StatusCode);

        // Whitespace-only full name -> 400 BadRequest
        var blankFullNameResp = await anonClient.PostAsJsonAsync("/auth/register", new RegisterRequest(
            Username: "valid_user_2",
            Email: "valid2@example.com",
            FullName: "   ",
            Password: "Password123!"));
        Assert.Equal(HttpStatusCode.BadRequest, blankFullNameResp.StatusCode);
    }

    [Fact]
    public async Task Login_ByEmailCaseInsensitive_Succeeds_AndInvalidPasswordReturnsUnauthorized()
    {
        await using var factory = new OrderApiTestFactory();
        using var anonClient = factory.CreateAnonymousClient();

        // Login with seeded customer email in mixed case
        var okResp = await anonClient.PostAsJsonAsync("/auth/login", new LoginRequest(
            UsernameOrEmail: "Customer@OrderSystem.Local",
            Password: "Customer@123"));
        Assert.Equal(HttpStatusCode.OK, okResp.StatusCode);

        var auth = await okResp.Content.ReadFromJsonAsync<AuthResponse>(JsonOptions);
        Assert.NotNull(auth);
        Assert.Equal("customer", auth.User.Username);
        Assert.Equal(UserRoles.Customer, auth.User.Role);
        Assert.False(string.IsNullOrWhiteSpace(auth.Token));

        // Wrong password -> 401 Unauthorized
        var badPasswordResp = await anonClient.PostAsJsonAsync("/auth/login", new LoginRequest(
            UsernameOrEmail: "customer@ordersystem.local",
            Password: "WrongPassword!"));
        Assert.Equal(HttpStatusCode.Unauthorized, badPasswordResp.StatusCode);
    }

    [Fact]
    public async Task AuthMeAndAuthUsers_EnforceAuthenticationAndAdminRole()
    {
        await using var factory = new OrderApiTestFactory();
        using var anonClient = factory.CreateAnonymousClient();

        // GET /auth/me without token -> 401
        var anonMe = await anonClient.GetAsync("/auth/me");
        Assert.Equal(HttpStatusCode.Unauthorized, anonMe.StatusCode);

        // Login as customer
        var customerLogin = await anonClient.PostAsJsonAsync("/auth/login", new LoginRequest("customer", "Customer@123"));
        Assert.Equal(HttpStatusCode.OK, customerLogin.StatusCode);
        var customerAuth = await customerLogin.Content.ReadFromJsonAsync<AuthResponse>(JsonOptions);
        Assert.NotNull(customerAuth);

        using var customerClient = factory.CreateClientForToken(customerAuth.Token);
        var customerMe = await customerClient.GetAsync("/auth/me");
        Assert.Equal(HttpStatusCode.OK, customerMe.StatusCode);
        var profile = await customerMe.Content.ReadFromJsonAsync<UserProfileResponse>(JsonOptions);
        Assert.NotNull(profile);
        Assert.Equal("customer", profile.Username);
        Assert.Equal(UserRoles.Customer, profile.Role);

        // GET /auth/users: Customer -> 403, Admin -> 200
        var customerUsers = await customerClient.GetAsync("/auth/users");
        Assert.Equal(HttpStatusCode.Forbidden, customerUsers.StatusCode);

        using var adminClient = factory.CreateClient();
        var adminUsers = await adminClient.GetAsync("/auth/users");
        Assert.Equal(HttpStatusCode.OK, adminUsers.StatusCode);
        var usersList = await adminUsers.Content.ReadFromJsonAsync<List<UserProfileResponse>>(JsonOptions);
        Assert.NotNull(usersList);
        Assert.Contains(usersList, u => u.Username == "admin" && u.Role == UserRoles.Admin);
        Assert.Contains(usersList, u => u.Username == "customer" && u.Role == UserRoles.Customer);
    }

    [Fact]
    public void JwtTokenService_RejectsTamperedExpiredExactBoundaryAlgNoneWrongIssuerAndMissingSub()
    {
        var options = new JwtOptions
        {
            Issuer = "DistributedOrderSystem.OrderApi",
            Audience = "DistributedOrderSystem.Clients",
            SecretKey = "UnitTest-Jwt-Secret-Key-At-Least-32-Bytes-Long!",
            ExpirationMinutes = 30
        };
        var service = new JwtTokenService(Options.Create(options));
        var user = new User
        {
            Id = Guid.NewGuid(),
            Username = "jwt_tester",
            Email = "jwt@example.com",
            FullName = "JWT Tester",
            Role = UserRoles.Customer
        };

        var (validToken, _) = service.GenerateToken(user);
        var principal = service.ValidateToken(validToken);
        Assert.NotNull(principal);

        // 1. Tampered signature
        var segments = validToken.Split('.');
        Assert.Equal(3, segments.Length);
        var flippedChar = segments[2][0] == 'A' ? 'B' : 'A';
        var tamperedToken = $"{segments[0]}.{segments[1]}.{flippedChar}{segments[2][1..]}";
        Assert.Null(service.ValidateToken(tamperedToken));

        // 2. Expired token (exp < nowUnix)
        var nowUnix = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        var expiredToken = CraftHs256Jwt(
            options.SecretKey,
            new { alg = "HS256", typ = "JWT" },
            new
            {
                sub = user.Id.ToString(),
                unique_name = user.Username,
                role = user.Role,
                iss = options.Issuer,
                aud = options.Audience,
                exp = nowUnix - 10
            });
        Assert.Null(service.ValidateToken(expiredToken));

        // 3. Exact boundary exp == nowUnix (RFC 7519 requires exp > nowUnix)
        while (DateTimeOffset.UtcNow.Millisecond > 300)
        {
            Thread.Sleep(15);
        }
        var boundaryUnix = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        var boundaryToken = CraftHs256Jwt(
            options.SecretKey,
            new { alg = "HS256", typ = "JWT" },
            new
            {
                sub = user.Id.ToString(),
                unique_name = user.Username,
                role = user.Role,
                iss = options.Issuer,
                aud = options.Audience,
                exp = boundaryUnix
            });
        Assert.Null(service.ValidateToken(boundaryToken));

        // 4. alg:none rejected
        var algNoneToken = CraftHs256Jwt(
            options.SecretKey,
            new { alg = "none", typ = "JWT" },
            new
            {
                sub = user.Id.ToString(),
                unique_name = user.Username,
                role = user.Role,
                iss = options.Issuer,
                aud = options.Audience,
                exp = nowUnix + 600
            });
        Assert.Null(service.ValidateToken(algNoneToken));

        // 5. Wrong issuer rejected
        var wrongIssuerToken = CraftHs256Jwt(
            options.SecretKey,
            new { alg = "HS256", typ = "JWT" },
            new
            {
                sub = user.Id.ToString(),
                unique_name = user.Username,
                role = user.Role,
                iss = "Wrong.Issuer",
                aud = options.Audience,
                exp = nowUnix + 600
            });
        Assert.Null(service.ValidateToken(wrongIssuerToken));

        // 6. Missing sub claim rejected
        var missingSubToken = CraftHs256Jwt(
            options.SecretKey,
            new { alg = "HS256", typ = "JWT" },
            new
            {
                unique_name = user.Username,
                role = user.Role,
                iss = options.Issuer,
                aud = options.Audience,
                exp = nowUnix + 600
            });
        Assert.Null(service.ValidateToken(missingSubToken));
    }

    [Fact]
    public async Task CorrelationIdHeader_IsPresentAndPreservedOn401And403Responses()
    {
        await using var factory = new OrderApiTestFactory();
        using var anonClient = factory.CreateAnonymousClient();

        // 401 without client-supplied X-Correlation-ID -> generated header present
        var unauthAuto = await anonClient.GetAsync("/orders");
        Assert.Equal(HttpStatusCode.Unauthorized, unauthAuto.StatusCode);
        Assert.True(unauthAuto.Headers.TryGetValues("X-Correlation-ID", out var autoCorr401));
        Assert.False(string.IsNullOrWhiteSpace(Assert.Single(autoCorr401)));

        // 401 with client-supplied X-Correlation-ID -> preserved
        using var unauthReq = new HttpRequestMessage(HttpMethod.Get, "/orders");
        unauthReq.Headers.Add("X-Correlation-ID", "client-trace-401");
        var unauthPreserved = await anonClient.SendAsync(unauthReq);
        Assert.Equal(HttpStatusCode.Unauthorized, unauthPreserved.StatusCode);
        Assert.True(unauthPreserved.Headers.TryGetValues("X-Correlation-ID", out var preserved401));
        Assert.Equal("client-trace-401", Assert.Single(preserved401));

        // 403 for Customer on Admin endpoint -> generated and preserved X-Correlation-ID
        var loginResp = await anonClient.PostAsJsonAsync("/auth/login", new LoginRequest("customer", "Customer@123"));
        var auth = await loginResp.Content.ReadFromJsonAsync<AuthResponse>(JsonOptions);
        Assert.NotNull(auth);
        using var customerClient = factory.CreateClientForToken(auth.Token);

        var forbiddenAuto = await customerClient.GetAsync("/auth/users");
        Assert.Equal(HttpStatusCode.Forbidden, forbiddenAuto.StatusCode);
        Assert.True(forbiddenAuto.Headers.TryGetValues("X-Correlation-ID", out var autoCorr403));
        Assert.False(string.IsNullOrWhiteSpace(Assert.Single(autoCorr403)));

        using var forbiddenReq = new HttpRequestMessage(HttpMethod.Get, "/auth/users");
        forbiddenReq.Headers.Add("X-Correlation-ID", "client-trace-403");
        var forbiddenPreserved = await customerClient.SendAsync(forbiddenReq);
        Assert.Equal(HttpStatusCode.Forbidden, forbiddenPreserved.StatusCode);
        Assert.True(forbiddenPreserved.Headers.TryGetValues("X-Correlation-ID", out var preserved403));
        Assert.Equal("client-trace-403", Assert.Single(preserved403));
    }

    [Fact]
    public async Task OrdersEndpoints_NonAdminMissingOrNonGuidNameIdentifier_ReturnsUnauthorized()
    {
        await using var factory = new OrderApiTestFactory();
        var jwtOptions = factory.Services.GetRequiredService<IOptions<JwtOptions>>().Value;
        var nowUnix = DateTimeOffset.UtcNow.ToUnixTimeSeconds();

        // Seed an order so GET /orders would have leaked data if the filter was skipped
        await factory.SeedOrdersAsync(new Order
        {
            Id = Guid.NewGuid(),
            UserId = Guid.NewGuid(),
            CustomerName = "Protected Customer Order",
            Status = OrderStatus.Pending,
            TotalAmount = 500_000m,
            Items = [new OrderItem { ProductName = "Laptop", Quantity = 1, UnitPrice = 500_000m }]
        });

        // 1. Validly signed token with non-GUID sub claim -> passes JwtAuthenticationHandler, rejected by OrdersController
        var nonGuidSubToken = CraftHs256Jwt(
            jwtOptions.SecretKey,
            new { alg = "HS256", typ = "JWT" },
            new
            {
                sub = "not-a-valid-guid",
                unique_name = "broken_customer",
                role = UserRoles.Customer,
                iss = jwtOptions.Issuer,
                aud = jwtOptions.Audience,
                exp = nowUnix + 600
            });

        using var brokenClient = factory.CreateClientForToken(nonGuidSubToken);
        var getOrdersResp = await brokenClient.GetAsync("/orders");
        var getMetricsResp = await brokenClient.GetAsync("/orders/metrics");
        var postOrderResp = await brokenClient.PostAsJsonAsync("/orders", new CreateOrderRequest(
            "Orphan Attempt",
            "orphan@example.com",
            [new CreateOrderItemRequest("USB Hub", 1, 250_000m)]));

        Assert.Equal(HttpStatusCode.Unauthorized, getOrdersResp.StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, getMetricsResp.StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, postOrderResp.StatusCode);

        // 2. Token missing sub claim entirely -> rejected with 401
        var missingSubToken = CraftHs256Jwt(
            jwtOptions.SecretKey,
            new { alg = "HS256", typ = "JWT" },
            new
            {
                unique_name = "no_sub_customer",
                role = UserRoles.Customer,
                iss = jwtOptions.Issuer,
                aud = jwtOptions.Audience,
                exp = nowUnix + 600
            });

        using var noSubClient = factory.CreateClientForToken(missingSubToken);
        Assert.Equal(HttpStatusCode.Unauthorized, (await noSubClient.GetAsync("/orders")).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await noSubClient.GetAsync("/orders/metrics")).StatusCode);
    }

    [Fact]
    public async Task Customer_ForbiddenFromModifyingDeletingCancellingOrRetryingAnotherUsersOrder()
    {
        await using var factory = new OrderApiTestFactory();
        using var anonClient = factory.CreateAnonymousClient();

        // Register Customer A and Customer B
        var regA = await anonClient.PostAsJsonAsync("/auth/register", new RegisterRequest(
            "owner_a", "ownera@example.com", "Owner A", "Password123!"));
        var regB = await anonClient.PostAsJsonAsync("/auth/register", new RegisterRequest(
            "other_b", "otherb@example.com", "Other B", "Password123!"));
        var authA = await regA.Content.ReadFromJsonAsync<AuthResponse>(JsonOptions);
        var authB = await regB.Content.ReadFromJsonAsync<AuthResponse>(JsonOptions);
        Assert.NotNull(authA);
        Assert.NotNull(authB);

        // Seed a Pending order and a Failed order owned by Customer A
        var pendingOrder = new Order
        {
            Id = Guid.NewGuid(),
            UserId = authA.User.Id,
            CustomerName = "Owner A Pending",
            Status = OrderStatus.Pending,
            TotalAmount = 1_000_000m,
            Items = [new OrderItem { ProductName = "Bàn phím cơ", Quantity = 1, UnitPrice = 1_000_000m }]
        };
        var failedOrder = new Order
        {
            Id = Guid.NewGuid(),
            UserId = authA.User.Id,
            CustomerName = "Owner A Failed",
            Status = OrderStatus.Failed,
            TotalAmount = 500_000m,
            Items = [new OrderItem { ProductName = "Chuột", Quantity = 1, UnitPrice = 500_000m }]
        };
        await factory.SeedOrdersAsync(pendingOrder, failedOrder);

        using var clientB = factory.CreateClientForToken(authB.Token);

        var putResp = await clientB.PutAsJsonAsync($"/orders/{pendingOrder.Id}", new UpdateOrderRequest(
            "Hijacked",
            null,
            [new CreateOrderItemRequest("Bàn phím cơ", 2, 1_000_000m)]));
        var deleteResp = await clientB.DeleteAsync($"/orders/{pendingOrder.Id}");
        var cancelResp = await clientB.PostAsync($"/orders/{pendingOrder.Id}/cancel", null);
        var retryResp = await clientB.PostAsync($"/orders/{failedOrder.Id}/retry", null);

        Assert.Equal(HttpStatusCode.Forbidden, putResp.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, deleteResp.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, cancelResp.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, retryResp.StatusCode);

        // Verify Customer A's orders remain unchanged
        using var clientA = factory.CreateClientForToken(authA.Token);
        var fetchedPending = await clientA.GetFromJsonAsync<OrderResponse>($"/orders/{pendingOrder.Id}", JsonOptions);
        var fetchedFailed = await clientA.GetFromJsonAsync<OrderResponse>($"/orders/{failedOrder.Id}", JsonOptions);
        Assert.NotNull(fetchedPending);
        Assert.NotNull(fetchedFailed);
        Assert.Equal("Pending", fetchedPending.Status);
        Assert.Equal("Owner A Pending", fetchedPending.CustomerName);
        Assert.Equal("Failed", fetchedFailed.Status);
    }

    [Fact]
    public async Task CreateOrder_IdempotencyKeyAcrossDifferentUsers_ReturnsConflict_WhileSameUserReplays()
    {
        await using var factory = new OrderApiTestFactory();
        using var anonClient = factory.CreateAnonymousClient();

        var regA = await anonClient.PostAsJsonAsync("/auth/register", new RegisterRequest(
            "idem_user_a", "idema@example.com", "Idem A", "Password123!"));
        var regB = await anonClient.PostAsJsonAsync("/auth/register", new RegisterRequest(
            "idem_user_b", "idemb@example.com", "Idem B", "Password123!"));
        var authA = await regA.Content.ReadFromJsonAsync<AuthResponse>(JsonOptions);
        var authB = await regB.Content.ReadFromJsonAsync<AuthResponse>(JsonOptions);
        Assert.NotNull(authA);
        Assert.NotNull(authB);

        const string sharedKey = "cross-user-idem-key-999";
        var payload = new CreateOrderRequest(
            "Idempotency Order",
            "idem@example.com",
            [new CreateOrderItemRequest("Chuột Logitech MX Master 3S", 1, 2_450_000m)]);

        using var clientA = factory.CreateClientForToken(authA.Token);
        using var reqA1 = new HttpRequestMessage(HttpMethod.Post, "/orders") { Content = JsonContent.Create(payload) };
        reqA1.Headers.Add("Idempotency-Key", sharedKey);
        var resA1 = await clientA.SendAsync(reqA1);
        Assert.Equal(HttpStatusCode.Created, resA1.StatusCode);

        // Same user replays -> 200 OK + X-Idempotent-Replay: true
        using var reqA2 = new HttpRequestMessage(HttpMethod.Post, "/orders") { Content = JsonContent.Create(payload) };
        reqA2.Headers.Add("Idempotency-Key", sharedKey);
        var resA2 = await clientA.SendAsync(reqA2);
        Assert.Equal(HttpStatusCode.OK, resA2.StatusCode);
        Assert.True(resA2.Headers.TryGetValues("X-Idempotent-Replay", out var replayHeader));
        Assert.Contains("true", replayHeader);

        // Different user reuses same Idempotency-Key -> 409 Conflict
        using var clientB = factory.CreateClientForToken(authB.Token);
        using var reqB = new HttpRequestMessage(HttpMethod.Post, "/orders") { Content = JsonContent.Create(payload) };
        reqB.Headers.Add("Idempotency-Key", sharedKey);
        var resB = await clientB.SendAsync(reqB);
        Assert.Equal(HttpStatusCode.Conflict, resB.StatusCode);

        Assert.Single(factory.Publisher.PublishedProcessMessages);
    }

    [Fact]
    public async Task Admin_AllowedOnDlqEndpoints_AndCanAccessAndManageUnownedLegacyOrders()
    {
        await using var factory = new OrderApiTestFactory();
        using var anonClient = factory.CreateAnonymousClient();
        using var adminClient = factory.CreateClient();

        // Customer blocked from POST /dlq/replay and POST /dlq/simulate
        var customerLogin = await anonClient.PostAsJsonAsync("/auth/login", new LoginRequest("customer", "Customer@123"));
        var customerAuth = await customerLogin.Content.ReadFromJsonAsync<AuthResponse>(JsonOptions);
        Assert.NotNull(customerAuth);
        using var customerClient = factory.CreateClientForToken(customerAuth.Token);

        Assert.Equal(HttpStatusCode.Forbidden, (await customerClient.PostAsync("/dlq/replay", null)).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await customerClient.PostAsync("/dlq/simulate", null)).StatusCode);

        // Admin allowed on GET /dlq, POST /dlq/replay, POST /dlq/simulate
        Assert.Equal(HttpStatusCode.OK, (await adminClient.GetAsync("/dlq")).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await adminClient.PostAsync("/dlq/replay", null)).StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, (await adminClient.PostAsync("/dlq/simulate", null)).StatusCode);

        // Seed an unowned legacy order (UserId = null)
        var legacyOrder = new Order
        {
            Id = Guid.NewGuid(),
            UserId = null,
            CustomerName = "Legacy Customer",
            CustomerEmail = "legacy@example.com",
            Status = OrderStatus.Pending,
            StatusNote = "Pre-auth legacy order",
            TotalAmount = 500_000m,
            Items = [new OrderItem { ProductName = "USB-C Hub", Quantity = 1, UnitPrice = 500_000m }]
        };
        await factory.SeedOrdersAsync(legacyOrder);

        // Customer cannot see or access legacy order
        var customerList = await customerClient.GetFromJsonAsync<List<OrderResponse>>("/orders", JsonOptions);
        Assert.NotNull(customerList);
        Assert.DoesNotContain(customerList, o => o.Id == legacyOrder.Id);
        Assert.Equal(HttpStatusCode.Forbidden, (await customerClient.GetAsync($"/orders/{legacyOrder.Id}")).StatusCode);

        // Admin can list, get, update, cancel, retry, and delete legacy order
        var adminList = await adminClient.GetFromJsonAsync<List<OrderResponse>>("/orders", JsonOptions);
        Assert.NotNull(adminList);
        Assert.Contains(adminList, o => o.Id == legacyOrder.Id);

        Assert.Equal(HttpStatusCode.OK, (await adminClient.GetAsync($"/orders/{legacyOrder.Id}")).StatusCode);

        var putLegacy = await adminClient.PutAsJsonAsync($"/orders/{legacyOrder.Id}", new UpdateOrderRequest(
            "Legacy Updated",
            "legacy@example.com",
            [new CreateOrderItemRequest("USB-C Hub", 2, 500_000m)]));
        Assert.Equal(HttpStatusCode.OK, putLegacy.StatusCode);

        Assert.Equal(HttpStatusCode.OK, (await adminClient.PostAsync($"/orders/{legacyOrder.Id}/cancel", null)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await adminClient.PostAsync($"/orders/{legacyOrder.Id}/retry", null)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await adminClient.DeleteAsync($"/orders/{legacyOrder.Id}")).StatusCode);
    }

    [Fact]
    public async Task ProductsRestock_EnforcesAdminRoleValidationAndNotFound()
    {
        await using var factory = new OrderApiTestFactory();
        using var anonClient = factory.CreateAnonymousClient();
        using var adminClient = factory.CreateClient();

        var products = await anonClient.GetFromJsonAsync<List<ProductResponse>>("/products", JsonOptions);
        Assert.NotNull(products);
        var product = products[0];

        // Customer -> 403 Forbidden
        var loginResp = await anonClient.PostAsJsonAsync("/auth/login", new LoginRequest("customer", "Customer@123"));
        var customerAuth = await loginResp.Content.ReadFromJsonAsync<AuthResponse>(JsonOptions);
        Assert.NotNull(customerAuth);
        using var customerClient = factory.CreateClientForToken(customerAuth.Token);
        var customerRestock = await customerClient.PostAsJsonAsync(
            $"/products/{product.Id}/restock",
            new RestockProductRequest(5));
        Assert.Equal(HttpStatusCode.Forbidden, customerRestock.StatusCode);

        // Admin with non-positive quantities -> 400 BadRequest
        var zeroRestock = await adminClient.PostAsJsonAsync(
            $"/products/{product.Id}/restock",
            new RestockProductRequest(0));
        var negativeRestock = await adminClient.PostAsJsonAsync(
            $"/products/{product.Id}/restock",
            new RestockProductRequest(-3));
        Assert.Equal(HttpStatusCode.BadRequest, zeroRestock.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, negativeRestock.StatusCode);

        // Admin with missing product -> 404 NotFound
        var missingRestock = await adminClient.PostAsJsonAsync(
            $"/products/{Guid.NewGuid()}/restock",
            new RestockProductRequest(5));
        Assert.Equal(HttpStatusCode.NotFound, missingRestock.StatusCode);

        // Admin with valid quantity -> 200 OK and stock incremented
        var validRestock = await adminClient.PostAsJsonAsync(
            $"/products/{product.Id}/restock",
            new RestockProductRequest(12));
        Assert.Equal(HttpStatusCode.OK, validRestock.StatusCode);
        var restocked = await validRestock.Content.ReadFromJsonAsync<ProductResponse>(JsonOptions);
        Assert.NotNull(restocked);
        Assert.Equal(product.StockQuantity + 12, restocked.StockQuantity);
    }

    private static string CraftHs256Jwt(string secretKey, object headerObj, object payloadObj)
    {
        var encodedHeader = Base64UrlEncode(JsonSerializer.SerializeToUtf8Bytes(headerObj, JsonOptions));
        var encodedPayload = Base64UrlEncode(JsonSerializer.SerializeToUtf8Bytes(payloadObj, JsonOptions));
        var signingInput = $"{encodedHeader}.{encodedPayload}";
        using var hmac = new HMACSHA256(Encoding.UTF8.GetBytes(secretKey));
        var signature = Base64UrlEncode(hmac.ComputeHash(Encoding.UTF8.GetBytes(signingInput)));
        return $"{signingInput}.{signature}";
    }

    private static string Base64UrlEncode(byte[] bytes)
        => Convert.ToBase64String(bytes)
            .TrimEnd('=')
            .Replace('+', '-')
            .Replace('/', '_');

    private sealed class OrderApiTestFactory : WebApplicationFactory<OrderApiProgram>
    {
        private readonly string _databaseName = $"OrderApiTests_{Guid.NewGuid():N}";

        public FakeOrderMessagePublisher Publisher { get; } = new();

        public new HttpClient CreateClient()
        {
            var client = base.CreateClient();
            using var scope = Services.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
            var admin = db.Users.First(u => u.Role == UserRoles.Admin);
            var tokenService = scope.ServiceProvider.GetRequiredService<IJwtTokenService>();
            var (token, _) = tokenService.GenerateToken(admin);
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return client;
        }

        public HttpClient CreateAnonymousClient() => base.CreateClient();

        public HttpClient CreateClientForToken(string token)
        {
            var client = base.CreateClient();
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return client;
        }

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
