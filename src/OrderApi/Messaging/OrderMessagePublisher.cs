using Microsoft.Extensions.Options;
using RabbitMQ.Client;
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
    private readonly RabbitMqOptions _options;
    private readonly ILogger<OrderMessagePublisher> _logger;
    private readonly object _sync = new();
    private IConnection? _connection;
    private IModel? _channel;

    public OrderMessagePublisher(
        IOptions<RabbitMqOptions> options,
        ILogger<OrderMessagePublisher> logger)
    {
        _options = options.Value;
        _logger = logger;
    }

    public void PublishOrderToProcess(ProcessOrderMessage message)
    {
        lock (_sync)
        {
            var channel = EnsureChannel();
            RabbitMqHelper.PublishJson(
                channel,
                exchange: string.Empty,
                routingKey: RabbitMqTopology.OrderProcessQueue,
                payload: message);

            _logger.LogInformation(
                "Queued order {OrderId} to {Queue}",
                message.OrderId,
                RabbitMqTopology.OrderProcessQueue);
        }
    }

    public void PublishStatusChanged(OrderStatusChangedEvent statusEvent)
    {
        lock (_sync)
        {
            var channel = EnsureChannel();
            RabbitMqHelper.PublishJson(
                channel,
                exchange: RabbitMqTopology.OrderEventsExchange,
                routingKey: RabbitMqTopology.OrderStatusChangedRoutingKey,
                payload: statusEvent);

            _logger.LogInformation(
                "Published status event for order {OrderId}: {Previous} -> {New}",
                statusEvent.OrderId,
                statusEvent.PreviousStatus,
                statusEvent.NewStatus);
        }
    }

    private IModel EnsureChannel()
    {
        if (_connection is { IsOpen: true } && _channel is { IsOpen: true })
        {
            return _channel;
        }

        _channel?.Dispose();
        _connection?.Dispose();

        _connection = RabbitMqHelper.ConnectWithRetry(_options, _logger);
        _channel = _connection.CreateModel();
        RabbitMqHelper.DeclareTopology(_channel);
        return _channel;
    }

    public void Dispose()
    {
        lock (_sync)
        {
            _channel?.Dispose();
            _connection?.Dispose();
        }
    }
}
