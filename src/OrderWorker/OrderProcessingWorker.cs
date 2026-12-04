using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts;
using Shared.Data;
using Shared.Messaging;

namespace OrderWorker;

public class OrderProcessingWorker : BackgroundService, IOrderStatusEventPublisher
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly RabbitMqOptions _rabbitOptions;
    private readonly WorkerOptions _workerOptions;
    private readonly ILogger<OrderProcessingWorker> _logger;
    private readonly object _channelSync = new();

    private IConnection? _connection;
    private IModel? _channel;
    private string? _consumerTag;

    public OrderProcessingWorker(
        IServiceScopeFactory scopeFactory,
        IOptions<RabbitMqOptions> rabbitOptions,
        IOptions<WorkerOptions> workerOptions,
        ILogger<OrderProcessingWorker> logger)
    {
        _scopeFactory = scopeFactory;
        _rabbitOptions = rabbitOptions.Value;
        _workerOptions = workerOptions.Value;
        _logger = logger;
    }

    public void PublishStatusChanged(OrderStatusChangedEvent statusEvent)
    {
        lock (_channelSync)
        {
            if (_channel is not { IsOpen: true })
            {
                throw new InvalidOperationException("RabbitMQ channel is closed.");
            }

            RabbitMqHelper.PublishJson(
                _channel,
                exchange: RabbitMqTopology.OrderEventsExchange,
                routingKey: RabbitMqTopology.OrderStatusChangedRoutingKey,
                payload: statusEvent,
                correlationId: statusEvent.CorrelationId);
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Yield immediately so Host finishes starting and Ctrl+C works right away on Windows.
        await Task.Yield();

        await EnsureDatabaseReadyAsync(stoppingToken);

        while (!stoppingToken.IsCancellationRequested)
        {
            using var reconnectCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            try
            {
                CleanupRabbitMq();

                var workerId = _workerOptions.ResolveWorkerId();
                var connection = await RabbitMqHelper.ConnectWithRetryAsync(
                    _rabbitOptions,
                    _logger,
                    clientProvidedName: workerId,
                    cancellationToken: stoppingToken);

                var channel = connection.CreateModel();
                RabbitMqHelper.DeclareTopology(channel);
                channel.BasicQos(prefetchSize: 0, prefetchCount: 1, global: false);

                lock (_channelSync)
                {
                    _connection = connection;
                    _channel = channel;
                }

                connection.ConnectionShutdown += (_, args) =>
                {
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
                        _logger.LogInformation("RabbitMQ connection recovered successfully.");
                    };

                    autoConnection.ConnectionRecoveryError += (_, args) =>
                    {
                        _logger.LogWarning(args.Exception, "RabbitMQ automatic recovery attempt failed. Retrying...");
                    };
                }

                channel.ModelShutdown += (_, args) =>
                {
                    if (!stoppingToken.IsCancellationRequested && connection.IsOpen)
                    {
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
                        _logger.LogWarning("RabbitMQ consumer cancelled by broker. Triggering reconnect...");
                        TryCancel(reconnectCts);
                    }
                    return Task.CompletedTask;
                };

                consumer.Received += async (_, ea) =>
                {
                    try
                    {
                        var handled = await HandleDeliveryAsync(ea, stoppingToken);
                        if (handled)
                        {
                            AckOrNackSafe(channel, ea.DeliveryTag, shouldAck: true, requeueOnNack: false);
                        }
                        else
                        {
                            RouteToDeadLetterAndAck(channel, ea, "Invalid or unprocessable ProcessOrderMessage payload");
                        }
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        // Host is shutting down; leave unacked so broker redelivers.
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Unhandled error while processing delivery {DeliveryTag}", ea.DeliveryTag);
                        if (ea.Redelivered)
                        {
                            RouteToDeadLetterAndAck(channel, ea, ex.Message);
                        }
                        else
                        {
                            AckOrNackSafe(channel, ea.DeliveryTag, shouldAck: false, requeueOnNack: true);
                        }
                    }
                };

                var consumerTag = channel.BasicConsume(
                    queue: RabbitMqTopology.OrderProcessQueue,
                    autoAck: false,
                    consumer: consumer);

                lock (_channelSync)
                {
                    _consumerTag = consumerTag;
                }

                _logger.LogInformation(
                    "OrderWorker [{WorkerId}] is listening on queue '{Queue}'",
                    workerId,
                    RabbitMqTopology.OrderProcessQueue);

                await Task.Delay(Timeout.Infinite, reconnectCts.Token);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("Reconnecting OrderWorker RabbitMQ consumer in 3s...");
                await DelaySafeAsync(TimeSpan.FromSeconds(3), stoppingToken);
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                _logger.LogError(ex, "OrderWorker RabbitMQ consumer encountered an error. Retrying in 3s...");
                await DelaySafeAsync(TimeSpan.FromSeconds(3), stoppingToken);
            }
            finally
            {
                CleanupRabbitMq();
            }
        }

        _logger.LogInformation("OrderWorker shutting down gracefully.");
        CleanupRabbitMq();
    }

    private async Task EnsureDatabaseReadyAsync(CancellationToken stoppingToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
        await OrderDbContext.EnsureCreatedWithRetryAsync(db, _logger, stoppingToken);
    }

    private async Task<bool> HandleDeliveryAsync(BasicDeliverEventArgs ea, CancellationToken cancellationToken)
    {
        ProcessOrderMessage? message;
        try
        {
            message = RabbitMqHelper.DeserializeJson<ProcessOrderMessage>(ea.Body);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to deserialize ProcessOrderMessage payload. Routing to DLQ.");
            return false;
        }

        if (message is null || message.OrderId == Guid.Empty)
        {
            _logger.LogWarning("Received null or empty OrderId in ProcessOrderMessage payload. Routing to DLQ.");
            return false;
        }

        await using var scope = _scopeFactory.CreateAsyncScope();
        var processor = scope.ServiceProvider.GetRequiredService<IOrderProcessor>();
        return await processor.ProcessOrderAsync(message, cancellationToken);
    }

    private void RouteToDeadLetterAndAck(IModel channel, BasicDeliverEventArgs ea, string failureReason)
    {
        var workerId = _workerOptions.ResolveWorkerId();
        lock (_channelSync)
        {
            if (!ReferenceEquals(_channel, channel) || !channel.IsOpen)
            {
                return;
            }

            try
            {
                RabbitMqHelper.PublishDeadLetter(
                    channel,
                    ea.Body,
                    failureReason,
                    workerId,
                    ea.BasicProperties?.CorrelationId);

                channel.BasicAck(ea.DeliveryTag, multiple: false);
                _logger.LogWarning(
                    "[{WorkerId}] Routed delivery {DeliveryTag} to DLQ '{DlqQueue}' (Reason: {Reason})",
                    workerId,
                    ea.DeliveryTag,
                    RabbitMqTopology.OrderProcessDeadLetterQueue,
                    failureReason);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to route delivery {DeliveryTag} to DLQ.", ea.DeliveryTag);
                if (ReferenceEquals(_channel, channel) && channel.IsOpen)
                {
                    try
                    {
                        channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: false);
                    }
                    catch
                    {
                        // Ignore NACK errors if channel closed concurrently.
                    }
                }
            }
        }
    }

    private void AckOrNackSafe(IModel channel, ulong deliveryTag, bool shouldAck, bool requeueOnNack)
    {
        lock (_channelSync)
        {
            if (!ReferenceEquals(_channel, channel) || !channel.IsOpen)
            {
                return;
            }

            if (shouldAck)
            {
                channel.BasicAck(deliveryTag, multiple: false);
            }
            else
            {
                channel.BasicNack(deliveryTag, multiple: false, requeue: requeueOnNack);
            }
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
            // Reconnect scope already disposed.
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
            // Host shutting down.
        }
    }

    private void CleanupRabbitMq()
    {
        lock (_channelSync)
        {
            if (_channel is { IsOpen: true } && !string.IsNullOrWhiteSpace(_consumerTag))
            {
                try
                {
                    _channel.BasicCancel(_consumerTag);
                }
                catch
                {
                    // Ignore cancellation errors during shutdown/reconnect.
                }
            }

            _consumerTag = null;

            try
            {
                _channel?.Dispose();
            }
            catch
            {
                // Ignore cleanup errors on already closed channel.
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
                // Ignore cleanup errors on already closed connection.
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
