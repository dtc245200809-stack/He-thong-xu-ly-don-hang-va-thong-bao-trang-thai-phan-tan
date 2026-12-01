using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Options;
using NotificationService.Hubs;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts;
using Shared.Messaging;

namespace NotificationService.Services;

public class OrderStatusEventConsumer : BackgroundService
{
    private readonly IHubContext<OrderNotificationHub> _hubContext;
    private readonly RabbitMqOptions _rabbitOptions;
    private readonly ILogger<OrderStatusEventConsumer> _logger;
    private readonly object _channelSync = new();

    private IConnection? _connection;
    private IModel? _channel;

    public OrderStatusEventConsumer(
        IHubContext<OrderNotificationHub> hubContext,
        IOptions<RabbitMqOptions> rabbitOptions,
        ILogger<OrderStatusEventConsumer> logger)
    {
        _hubContext = hubContext;
        _rabbitOptions = rabbitOptions.Value;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _connection = RabbitMqHelper.ConnectWithRetry(_rabbitOptions, _logger, stoppingToken);
        _channel = _connection.CreateModel();
        RabbitMqHelper.DeclareTopology(_channel);
        _channel.BasicQos(prefetchSize: 0, prefetchCount: 10, global: false);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.Received += async (_, ea) =>
        {
            try
            {
                var statusEvent = RabbitMqHelper.DeserializeJson<OrderStatusChangedEvent>(ea.Body);
                if (statusEvent is not null)
                {
                    await _hubContext.Clients.All.SendAsync(
                        "OrderStatusChanged",
                        statusEvent,
                        stoppingToken);

                    await _hubContext.Clients
                        .Group(OrderNotificationHub.GetOrderGroupName(statusEvent.OrderId.ToString()))
                        .SendAsync("SubscribedOrderStatusChanged", statusEvent, stoppingToken);

                    _logger.LogInformation(
                        "Broadcasted SignalR notification for order {OrderId}: {Previous} -> {New}",
                        statusEvent.OrderId,
                        statusEvent.PreviousStatus,
                        statusEvent.NewStatus);
                }

                lock (_channelSync)
                {
                    if (_channel.IsOpen)
                    {
                        _channel.BasicAck(ea.DeliveryTag, multiple: false);
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Host shutting down
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to process OrderStatusChangedEvent delivery {DeliveryTag}", ea.DeliveryTag);
                lock (_channelSync)
                {
                    if (_channel.IsOpen)
                    {
                        _channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: !ea.Redelivered);
                    }
                }
            }
        };

        _channel.BasicConsume(
            queue: RabbitMqTopology.NotificationStatusQueue,
            autoAck: false,
            consumer: consumer);

        _logger.LogInformation(
            "NotificationService is listening on queue '{Queue}'",
            RabbitMqTopology.NotificationStatusQueue);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    public override void Dispose()
    {
        _channel?.Dispose();
        _connection?.Dispose();
        base.Dispose();
    }
}
