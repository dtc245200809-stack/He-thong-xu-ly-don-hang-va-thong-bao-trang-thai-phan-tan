using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Shared.Contracts;
using Shared.Messaging;

namespace OrderApi.Messaging;

public interface IOrderMessagePublisher
{
    void PublishOrderToProcess(ProcessOrderMessage message);
    void PublishStatusChanged(OrderStatusChangedEvent statusEvent);
}

public sealed class OrderMessagePublisher : IOrderMessagePublisher, IDisposable
{
    private const int MaxConnectAttempts = 5;
    private static readonly TimeSpan ConnectRetryDelay = TimeSpan.FromSeconds(2);

    private readonly RabbitMqOptions _options;
    private readonly ILogger<OrderMessagePublisher> _logger;
    private readonly CancellationToken _shutdownToken;
    private readonly object _sync = new();
    private IConnection? _connection;
    private IModel? _channel;

    public OrderMessagePublisher(
        IOptions<RabbitMqOptions> options,
        ILogger<OrderMessagePublisher> logger,
        IHostApplicationLifetime? hostLifetime = null)
    {
        _options = options.Value;
        _logger = logger;
        _shutdownToken = hostLifetime?.ApplicationStopping ?? CancellationToken.None;
    }

    public bool IsConnected
    {
        get
        {
            lock (_sync)
            {
                return _connection is { IsOpen: true } && _channel is { IsOpen: true };
            }
        }
    }

    public void PublishOrderToProcess(ProcessOrderMessage message)
    {
        PublishWithReconnect(channel =>
        {
            RabbitMqHelper.PublishJson(
                channel,
                exchange: string.Empty,
                routingKey: RabbitMqTopology.OrderProcessQueue,
                payload: message,
                correlationId: message.CorrelationId);

            _logger.LogInformation(
                "Queued order {OrderId} to {Queue} (CorrelationId: {CorrelationId})",
                message.OrderId,
                RabbitMqTopology.OrderProcessQueue,
                message.CorrelationId ?? "-");
        });
    }

    public void PublishStatusChanged(OrderStatusChangedEvent statusEvent)
    {
        PublishWithReconnect(channel =>
        {
            RabbitMqHelper.PublishJson(
                channel,
                exchange: RabbitMqTopology.OrderEventsExchange,
                routingKey: RabbitMqTopology.OrderStatusChangedRoutingKey,
                payload: statusEvent,
                correlationId: statusEvent.CorrelationId);

            _logger.LogInformation(
                "Published status event for order {OrderId}: {Previous} -> {New}",
                statusEvent.OrderId,
                statusEvent.PreviousStatus,
                statusEvent.NewStatus);
        });
    }

    private void PublishWithReconnect(Action<IModel> publishAction)
    {
        lock (_sync)
        {
            try
            {
                var channel = EnsureChannel();
                publishAction(channel);
            }
            catch (Exception ex) when (ex is AlreadyClosedException or IOException or OperationInterruptedException)
            {
                _logger.LogWarning(ex, "RabbitMQ channel closed while publishing. Reconnecting and retrying once...");
                ResetChannel();
                var channel = EnsureChannel();
                publishAction(channel);
            }
        }
    }

    private IModel EnsureChannel()
    {
        if (_connection is { IsOpen: true } && _channel is { IsOpen: true })
        {
            return _channel;
        }

        ResetChannel();

        _connection = RabbitMqHelper.ConnectWithRetry(
            _options,
            _logger,
            clientProvidedName: "OrderApi",
            maxAttempts: MaxConnectAttempts,
            retryDelay: ConnectRetryDelay,
            cancellationToken: _shutdownToken);
        _channel = _connection.CreateModel();
        RabbitMqHelper.DeclareTopology(_channel);
        return _channel;
    }

    private void ResetChannel()
    {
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

    public void Dispose()
    {
        lock (_sync)
        {
            ResetChannel();
        }
    }
}
