using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace Shared.Messaging;

public static class RabbitMqTopology
{
    public const string OrderProcessQueue = "order.process.queue";
    public const string OrderEventsExchange = "order.events.exchange";
    public const string NotificationStatusQueue = "notification.order-status.queue";
    public const string OrderStatusChangedRoutingKey = "order.status.changed";
}

public static class RabbitMqHelper
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public static IConnection ConnectWithRetry(
        RabbitMqOptions options,
        ILogger logger,
        CancellationToken cancellationToken = default)
    {
        var factory = new ConnectionFactory
        {
            HostName = options.HostName,
            Port = options.Port,
            UserName = options.UserName,
            Password = options.Password,
            VirtualHost = options.VirtualHost,
            DispatchConsumersAsync = true,
            AutomaticRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(5)
        };

        var attempt = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            attempt++;
            try
            {
                var connection = factory.CreateConnection();
                logger.LogInformation(
                    "Connected to RabbitMQ at {Host}:{Port}",
                    options.HostName,
                    options.Port);
                return connection;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                logger.LogWarning(
                    ex,
                    "Unable to connect to RabbitMQ at {Host}:{Port} (attempt {Attempt}). Retrying in 3s...",
                    options.HostName,
                    options.Port,
                    attempt);
                cancellationToken.WaitHandle.WaitOne(TimeSpan.FromSeconds(3));
            }
        }

        throw new OperationCanceledException(cancellationToken);
    }

    public static void DeclareTopology(IModel channel)
    {
        channel.QueueDeclare(
            queue: RabbitMqTopology.OrderProcessQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null);

        channel.ExchangeDeclare(
            exchange: RabbitMqTopology.OrderEventsExchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            arguments: null);

        channel.QueueDeclare(
            queue: RabbitMqTopology.NotificationStatusQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null);

        channel.QueueBind(
            queue: RabbitMqTopology.NotificationStatusQueue,
            exchange: RabbitMqTopology.OrderEventsExchange,
            routingKey: RabbitMqTopology.OrderStatusChangedRoutingKey);
    }

    public static void PublishJson<T>(
        IModel channel,
        string exchange,
        string routingKey,
        T payload)
    {
        var json = JsonSerializer.Serialize(payload, JsonOptions);
        var body = Encoding.UTF8.GetBytes(json);

        var properties = channel.CreateBasicProperties();
        properties.Persistent = true;
        properties.ContentType = "application/json";

        channel.BasicPublish(
            exchange: exchange,
            routingKey: routingKey,
            basicProperties: properties,
            body: body);
    }

    public static T? DeserializeJson<T>(ReadOnlyMemory<byte> body)
    {
        var json = Encoding.UTF8.GetString(body.Span);
        return JsonSerializer.Deserialize<T>(json, JsonOptions);
    }
}
