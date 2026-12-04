extern alias NotificationApp;

using System.Net;
using System.Security.Claims;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Shared.Contracts;
using Xunit;
using NotificationProgram = NotificationApp::Program;
using OrderNotificationHub = NotificationApp::NotificationService.Hubs.OrderNotificationHub;
using OrderStatusEventConsumer = NotificationApp::NotificationService.Services.OrderStatusEventConsumer;

namespace DistributedOrderSystem.Tests;

public class NotificationServiceTests
{
    [Theory]
    [InlineData("ABC-123", "order-abc-123")]
    [InlineData("  550E8400-E29B-41D4-A716-446655440000  ", "order-550e8400-e29b-41d4-a716-446655440000")]
    public void GetOrderGroupName_NormalizesWhitespaceAndCase(string rawOrderId, string expectedGroup)
    {
        Assert.Equal(expectedGroup, OrderNotificationHub.GetOrderGroupName(rawOrderId));
    }

    [Fact]
    public async Task OrderNotificationHub_SubscribeAndUnsubscribe_ManagesNormalizedGroup()
    {
        var groups = new RecordingGroupManager();
        var hub = new OrderNotificationHub(NullLogger<OrderNotificationHub>.Instance)
        {
            Groups = groups,
            Context = new FakeHubCallerContext("conn-42")
        };

        await hub.SubscribeToOrder("  ABCDEF-01  ");
        await hub.UnsubscribeFromOrder("abcdef-01");

        var added = Assert.Single(groups.Added);
        Assert.Equal(("conn-42", "order-abcdef-01"), added);

        var removed = Assert.Single(groups.Removed);
        Assert.Equal(("conn-42", "order-abcdef-01"), removed);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public async Task OrderNotificationHub_SubscribeAndUnsubscribe_BlankOrderId_IsIgnored(string blankId)
    {
        var groups = new RecordingGroupManager();
        var hub = new OrderNotificationHub(NullLogger<OrderNotificationHub>.Instance)
        {
            Groups = groups,
            Context = new FakeHubCallerContext("conn-99")
        };

        await hub.SubscribeToOrder(blankId);
        await hub.UnsubscribeFromOrder(blankId);

        Assert.Empty(groups.Added);
        Assert.Empty(groups.Removed);
    }

    [Fact]
    public async Task GetHealth_AndGetConfig_AndDashboardRoot_ReturnExpectedResponses()
    {
        await using var factory = new NotificationServiceTestFactory();
        using var client = factory.CreateClient();

        // /health
        var healthResponse = await client.GetAsync("/health");
        Assert.Equal(HttpStatusCode.OK, healthResponse.StatusCode);
        using (var healthDoc = JsonDocument.Parse(await healthResponse.Content.ReadAsStringAsync()))
        {
            Assert.Equal("NotificationService", healthDoc.RootElement.GetProperty("service").GetString());
            Assert.Equal("Healthy", healthDoc.RootElement.GetProperty("status").GetString());
            Assert.False(healthDoc.RootElement.GetProperty("rabbitMqConnected").GetBoolean());
            Assert.Equal(0, healthDoc.RootElement.GetProperty("messagesBroadcasted").GetInt64());
        }

        // /config
        var configResponse = await client.GetAsync("/config");
        Assert.Equal(HttpStatusCode.OK, configResponse.StatusCode);
        using (var configDoc = JsonDocument.Parse(await configResponse.Content.ReadAsStringAsync()))
        {
            Assert.Equal("http://localhost:5001", configDoc.RootElement.GetProperty("orderApiUrl").GetString());
            Assert.Equal("/hubs/orders", configDoc.RootElement.GetProperty("hubPath").GetString());
        }

        // / serves Blazor InteractiveServer dashboard
        var dashboardResponse = await client.GetAsync("/");
        Assert.Equal(HttpStatusCode.OK, dashboardResponse.StatusCode);
        var html = await dashboardResponse.Content.ReadAsStringAsync();
        Assert.Contains("<!DOCTYPE html>", html, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("_framework/blazor.web.js", html, StringComparison.Ordinal);
        Assert.Contains("css/app.css", html, StringComparison.Ordinal);
        Assert.Contains("Hệ thống Xử lý Đơn hàng Phân tán", html, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SignalRHub_SubscribeAndUnsubscribe_ReceivesBroadcastAndOrderSpecificEvents()
    {
        await using var factory = new NotificationServiceTestFactory();
        var server = factory.Server;

        var broadcastReceived = new TaskCompletionSource<OrderStatusChangedEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
        var groupEvents = new List<OrderStatusChangedEvent>();
        var firstGroupReceived = new TaskCompletionSource<OrderStatusChangedEvent>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var connection = new HubConnectionBuilder()
            .WithUrl(new Uri(server.BaseAddress, "/hubs/orders"), options =>
            {
                options.HttpMessageHandlerFactory = _ => server.CreateHandler();
                options.Transports = HttpTransportType.LongPolling;
            })
            .Build();

        connection.On<OrderStatusChangedEvent>("OrderStatusChanged", evt =>
        {
            broadcastReceived.TrySetResult(evt);
        });

        connection.On<OrderStatusChangedEvent>("SubscribedOrderStatusChanged", evt =>
        {
            lock (groupEvents)
            {
                groupEvents.Add(evt);
            }
            firstGroupReceived.TrySetResult(evt);
        });

        await connection.StartAsync();

        var orderId = Guid.NewGuid();
        await connection.InvokeAsync("SubscribeToOrder", orderId.ToString().ToUpperInvariant());

        var hubContext = factory.Services.GetRequiredService<IHubContext<OrderNotificationHub>>();
        var firstEvent = new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: orderId,
            CustomerName: "Khách hàng SignalR",
            PreviousStatus: "Pending",
            NewStatus: "Processing",
            Note: "Worker picked up the order.",
            TotalAmount: 1_200_000m,
            OccurredAt: DateTime.UtcNow);

        await hubContext.Clients.All.SendAsync("OrderStatusChanged", firstEvent);
        await hubContext.Clients
            .Group(OrderNotificationHub.GetOrderGroupName(orderId.ToString()))
            .SendAsync("SubscribedOrderStatusChanged", firstEvent);

        var receivedBroadcast = await broadcastReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var receivedGroup = await firstGroupReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(orderId, receivedBroadcast.OrderId);
        Assert.Equal("Processing", receivedBroadcast.NewStatus);
        Assert.Equal(orderId, receivedGroup.OrderId);
        Assert.Equal("Processing", receivedGroup.NewStatus);

        // Unsubscribe and verify no second group event arrives
        await connection.InvokeAsync("UnsubscribeFromOrder", orderId.ToString());

        var secondEvent = firstEvent with { EventId = Guid.NewGuid(), PreviousStatus = "Processing", NewStatus = "Completed" };
        await hubContext.Clients
            .Group(OrderNotificationHub.GetOrderGroupName(orderId.ToString()))
            .SendAsync("SubscribedOrderStatusChanged", secondEvent);

        await Task.Delay(250);
        lock (groupEvents)
        {
            Assert.Single(groupEvents);
        }
    }

    private sealed class NotificationServiceTestFactory : WebApplicationFactory<NotificationProgram>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment("Development");
            builder.ConfigureServices(services =>
            {
                // Keep OrderStatusEventConsumer singleton for /health, but stop the background RabbitMQ loop in tests.
                var hostedDescriptors = services
                    .Where(d => d.ServiceType == typeof(IHostedService))
                    .ToList();

                foreach (var descriptor in hostedDescriptors)
                {
                    if (descriptor.ImplementationType == typeof(OrderStatusEventConsumer) ||
                        descriptor.ImplementationFactory is not null)
                    {
                        services.Remove(descriptor);
                    }
                }
            });
        }
    }

    private sealed class RecordingGroupManager : IGroupManager
    {
        public List<(string ConnectionId, string GroupName)> Added { get; } = [];
        public List<(string ConnectionId, string GroupName)> Removed { get; } = [];

        public Task AddToGroupAsync(string connectionId, string groupName, CancellationToken cancellationToken = default)
        {
            Added.Add((connectionId, groupName));
            return Task.CompletedTask;
        }

        public Task RemoveFromGroupAsync(string connectionId, string groupName, CancellationToken cancellationToken = default)
        {
            Removed.Add((connectionId, groupName));
            return Task.CompletedTask;
        }
    }

    private sealed class FakeHubCallerContext : HubCallerContext
    {
        public FakeHubCallerContext(string connectionId) => ConnectionId = connectionId;

        public override string ConnectionId { get; }
        public override string? UserIdentifier => null;
        public override ClaimsPrincipal? User => null;
        public override IDictionary<object, object?> Items { get; } = new Dictionary<object, object?>();
        public override IFeatureCollection Features { get; } = new FeatureCollection();
        public override CancellationToken ConnectionAborted => CancellationToken.None;
        public override void Abort() { }
    }
}
