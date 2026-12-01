using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts;
using Shared.Data;
using Shared.Entities;
using Shared.Messaging;

namespace OrderWorker;

public class OrderProcessingWorker : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly RabbitMqOptions _rabbitOptions;
    private readonly WorkerOptions _workerOptions;
    private readonly ILogger<OrderProcessingWorker> _logger;
    private readonly object _channelSync = new();

    private IConnection? _connection;
    private IModel? _channel;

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

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _connection = RabbitMqHelper.ConnectWithRetry(_rabbitOptions, _logger, stoppingToken);
        _channel = _connection.CreateModel();
        RabbitMqHelper.DeclareTopology(_channel);
        _channel.BasicQos(prefetchSize: 0, prefetchCount: 1, global: false);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.Received += async (_, ea) =>
        {
            var shouldAck = false;
            try
            {
                shouldAck = await HandleMessageAsync(ea, stoppingToken);
                lock (_channelSync)
                {
                    if (shouldAck)
                    {
                        _channel.BasicAck(ea.DeliveryTag, multiple: false);
                    }
                    else
                    {
                        _channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: !ea.Redelivered);
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Host is shutting down; leave unacked so broker redelivers.
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unhandled error while processing delivery {DeliveryTag}", ea.DeliveryTag);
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
            queue: RabbitMqTopology.OrderProcessQueue,
            autoAck: false,
            consumer: consumer);

        _logger.LogInformation(
            "OrderWorker is listening on queue '{Queue}'",
            RabbitMqTopology.OrderProcessQueue);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    private async Task<bool> HandleMessageAsync(BasicDeliverEventArgs ea, CancellationToken cancellationToken)
    {
        var message = RabbitMqHelper.DeserializeJson<ProcessOrderMessage>(ea.Body);
        if (message is null)
        {
            _logger.LogWarning("Received null or invalid ProcessOrderMessage payload. Discarding.");
            return true;
        }

        _logger.LogInformation("Received order {OrderId} for customer {Customer}", message.OrderId, message.CustomerName);

        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();

        var order = await db.Orders
            .Include(o => o.Items)
            .FirstOrDefaultAsync(o => o.Id == message.OrderId, cancellationToken);

        if (order is null)
        {
            _logger.LogWarning("Order {OrderId} not found in database. Skipping.", message.OrderId);
            return true;
        }

        if (order.Status is OrderStatus.Completed or OrderStatus.Failed)
        {
            _logger.LogInformation("Order {OrderId} already finalized ({Status}). Skipping.", order.Id, order.Status);
            return true;
        }

        await TransitionOrderStatusAsync(
            db,
            order,
            OrderStatus.Processing,
            "Worker picked up the order and started processing.",
            cancellationToken);

        if (_workerOptions.ProcessingDelayMs > 0)
        {
            await Task.Delay(_workerOptions.ProcessingDelayMs, cancellationToken);
        }

        var (isSuccess, finalNote) = EvaluateOrder(order);
        var finalStatus = isSuccess ? OrderStatus.Completed : OrderStatus.Failed;

        await TransitionOrderStatusAsync(db, order, finalStatus, finalNote, cancellationToken);

        _logger.LogInformation("Finished order {OrderId} with status {Status}", order.Id, finalStatus);
        return true;
    }

    private async Task TransitionOrderStatusAsync(
        OrderDbContext db,
        Order order,
        OrderStatus newStatus,
        string note,
        CancellationToken cancellationToken)
    {
        var previousStatus = order.Status.ToString();
        var now = DateTime.UtcNow;

        order.Status = newStatus;
        order.StatusNote = note;
        order.UpdatedAt = now;

        await db.SaveChangesAsync(cancellationToken);

        var statusEvent = new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            CustomerName: order.CustomerName,
            PreviousStatus: previousStatus,
            NewStatus: newStatus.ToString(),
            Note: note,
            TotalAmount: order.TotalAmount,
            OccurredAt: now);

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
                payload: statusEvent);
        }

        _logger.LogInformation(
            "Order {OrderId} transitioned: {Previous} -> {New}",
            order.Id,
            previousStatus,
            newStatus);
    }

    private (bool IsSuccess, string Note) EvaluateOrder(Order order)
    {
        if (order.Items.Count == 0)
        {
            return (false, "Order validation failed: no items found.");
        }

        var overLimitItem = order.Items.FirstOrDefault(i => i.Quantity > 100);
        if (overLimitItem is not null)
        {
            return (false, $"Insufficient inventory for '{overLimitItem.ProductName}' (requested {overLimitItem.Quantity}, max 100).");
        }

        var unavailableItem = order.Items.FirstOrDefault(i =>
            i.ProductName.Contains("fail", StringComparison.OrdinalIgnoreCase) ||
            i.ProductName.Contains("outofstock", StringComparison.OrdinalIgnoreCase));
        if (unavailableItem is not null)
        {
            return (false, $"Product '{unavailableItem.ProductName}' is currently out of stock.");
        }

        if (_workerOptions.SimulatedFailureRate > 0 &&
            Random.Shared.NextDouble() < _workerOptions.SimulatedFailureRate)
        {
            return (false, "Payment authorization failed during simulated processing.");
        }

        return (true, "Order verified, paid, and completed successfully.");
    }

    public override void Dispose()
    {
        _channel?.Dispose();
        _connection?.Dispose();
        base.Dispose();
    }
}
