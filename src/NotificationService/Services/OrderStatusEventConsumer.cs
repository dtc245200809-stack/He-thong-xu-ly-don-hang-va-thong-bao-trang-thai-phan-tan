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
    private readonly object _statusSync = new();

    private IConnection? _connection;
    private IModel? _channel;
    private long _messagesBroadcasted;
    private DateTime? _lastConnectedAt;
    private string? _lastError;

    public bool IsConnected
    {
        get
        {
            lock (_channelSync)
            {
                return _connection is { IsOpen: true } && _channel is { IsOpen: true };
            }
        }
    }

    public DateTime? LastConnectedAt
    {
        get
        {
            lock (_statusSync)
            {
                return _lastConnectedAt;
            }
        }
        private set
        {
            lock (_statusSync)
            {
                _lastConnectedAt = value;
            }
        }
    }

    public string? LastError
    {
        get
        {
            lock (_statusSync)
            {
                return _lastError;
            }
        }
        private set
        {
            lock (_statusSync)
            {
                _lastError = value;
            }
        }
    }

    public long MessagesBroadcasted => Interlocked.Read(ref _messagesBroadcasted);

    public event Action<OrderStatusChangedEvent>? StatusEventReceived;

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
        // Yield immediately so Kestrel starts serving /health, SignalR Hub, and Dashboard
        // even if RabbitMQ is still starting up on Windows.
        await Task.Yield();

        while (!stoppingToken.IsCancellationRequested)
        {
            using var reconnectCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            try
            {
                CleanupRabbitMq();

                var connection = await RabbitMqHelper.ConnectWithRetryAsync(
                    _rabbitOptions,
                    _logger,
                    clientProvidedName: "NotificationService",
                    cancellationToken: stoppingToken);

                var channel = connection.CreateModel();
                RabbitMqHelper.DeclareTopology(channel);
                channel.BasicQos(prefetchSize: 0, prefetchCount: 10, global: false);

                lock (_channelSync)
                {
                    _connection = connection;
                    _channel = channel;
                }

                MarkConnected();

                connection.ConnectionShutdown += (_, args) =>
                {
                    LastError = $"RabbitMQ connection closed: {args.ReplyText} (code {args.ReplyCode})";
                    if (!stoppingToken.IsCancellationRequested)
                    {
                        _logger.LogWarning(
                            "RabbitMQ connection shutdown: {ReplyText} (code {ReplyCode}). Waiting for recovery...",
                            args.ReplyText,
                            args.ReplyCode);
                    }
                };

                if (connection is IAutorecoveringConnection autoConnection)
                {
                    autoConnection.RecoverySucceeded += (_, _) =>
                    {
                        MarkConnected();
                        _logger.LogInformation("RabbitMQ connection recovered successfully.");
                    };

                    autoConnection.ConnectionRecoveryError += (_, args) =>
                    {
                        LastError = args.Exception.Message;
                        _logger.LogWarning(args.Exception, "RabbitMQ automatic recovery attempt failed. Retrying...");
                    };
                }

                channel.ModelShutdown += (_, args) =>
                {
                    if (!stoppingToken.IsCancellationRequested && connection.IsOpen)
                    {
                        LastError = $"RabbitMQ channel closed: {args.ReplyText} (code {args.ReplyCode})";
                        _logger.LogWarning(
                            "RabbitMQ channel shutdown while connection open: {ReplyText}. Triggering reconnect...",
                            args.ReplyText);
                        TryCancel(reconnectCts);
                    }
                };

                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.ConsumerCancelled += (_, _) =>
                {
                    if (!stoppingToken.IsCancellationRequested)
                    {
                        LastError = "RabbitMQ consumer was cancelled by broker.";
                        _logger.LogWarning("RabbitMQ consumer cancelled by broker. Triggering reconnect...");
                        TryCancel(reconnectCts);
                    }
                    return Task.CompletedTask;
                };

                consumer.Received += async (_, ea) =>
                {
                    try
                    {
                        var statusEvent = RabbitMqHelper.DeserializeJson<OrderStatusChangedEvent>(ea.Body);
                        if (statusEvent is null)
                        {
                            _logger.LogWarning("Received null or invalid OrderStatusChangedEvent payload. Discarding.");
                        }
                        else
                        {
                            await _hubContext.Clients.All.SendAsync(
                                "OrderStatusChanged",
                                statusEvent,
                                stoppingToken);

                            var orderGroup = OrderNotificationHub.GetOrderGroupName(statusEvent.OrderId.ToString());
                            await _hubContext.Clients
                                .Group(orderGroup)
                                .SendAsync("SubscribedOrderStatusChanged", statusEvent, stoppingToken);

                            Interlocked.Increment(ref _messagesBroadcasted);

                            NotifyStatusEventReceived(statusEvent);

                            _logger.LogInformation(
                                "Broadcasted SignalR notification for order {OrderId}: {Previous} -> {New}",
                                statusEvent.OrderId,
                                statusEvent.PreviousStatus,
                                statusEvent.NewStatus);
                        }

                        lock (_channelSync)
                        {
                            if (ReferenceEquals(_channel, channel) && channel.IsOpen)
                            {
                                channel.BasicAck(ea.DeliveryTag, multiple: false);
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
                            if (ReferenceEquals(_channel, channel) && channel.IsOpen)
                            {
                                channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: !ea.Redelivered);
                            }
                        }
                    }
                };

                channel.BasicConsume(
                    queue: RabbitMqTopology.NotificationStatusQueue,
                    autoAck: false,
                    consumer: consumer);

                _logger.LogInformation(
                    "NotificationService is listening on queue '{Queue}'",
                    RabbitMqTopology.NotificationStatusQueue);

                await Task.Delay(Timeout.Infinite, reconnectCts.Token);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("Reconnecting NotificationService RabbitMQ consumer in 3s...");
                await DelaySafeAsync(TimeSpan.FromSeconds(3), stoppingToken);
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                LastError = ex.Message;
                _logger.LogError(ex, "RabbitMQ consumer encountered an error. Retrying in 3s...");
                await DelaySafeAsync(TimeSpan.FromSeconds(3), stoppingToken);
            }
            finally
            {
                CleanupRabbitMq();
            }
        }
    }

    private void NotifyStatusEventReceived(OrderStatusChangedEvent statusEvent)
    {
        var handlers = StatusEventReceived;
        if (handlers is null)
        {
            return;
        }

        foreach (var handler in handlers.GetInvocationList().Cast<Action<OrderStatusChangedEvent>>())
        {
            try
            {
                handler(statusEvent);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "StatusEventReceived subscriber failed for order {OrderId} (EventId: {EventId}).",
                    statusEvent.OrderId,
                    statusEvent.EventId);
            }
        }
    }

    private void MarkConnected()
    {
        lock (_statusSync)
        {
            _lastConnectedAt = DateTime.UtcNow;
            _lastError = null;
        }
    }

    private static void TryCancel(CancellationTokenSource cts)
    {
        try
        {
            if (!cts.IsCancellationRequested)
            {
                cts.Cancel();
            }
        }
        catch (ObjectDisposedException)
        {
            // Scope already exited
        }
    }

    private static async Task DelaySafeAsync(TimeSpan delay, CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(delay, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            // Host shutting down
        }
    }

    private void CleanupRabbitMq()
    {
        lock (_channelSync)
        {
            try
            {
                _channel?.Dispose();
            }
            catch
            {
                // Ignore cleanup errors on already closed channel
            }
            finally
            {
                _channel = null;
            }

            try
            {
                _connection?.Dispose();
            }
            catch
            {
                // Ignore cleanup errors on already closed connection
            }
            finally
            {
                _connection = null;
            }
        }
    }

    public override void Dispose()
    {
        CleanupRabbitMq();
        base.Dispose();
    }
}
