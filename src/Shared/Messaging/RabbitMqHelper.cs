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
    public const string OrderDeadLetterExchange = "order.dlx.exchange";
    public const string OrderProcessDeadLetterQueue = "order.process.dlq";
    public const string OrderProcessDeadLetterRoutingKey = "order.process.dlq";
}

public static class RabbitMqHelper
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public static IConnection ConnectWithRetry(
        RabbitMqOptions options,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => ConnectWithRetry(options, logger, clientProvidedName: null, maxAttempts: null, retryDelay: TimeSpan.FromSeconds(3), cancellationToken);

    public static IConnection ConnectWithRetry(
        RabbitMqOptions options,
        ILogger logger,
        string? clientProvidedName,
        int? maxAttempts = null,
        TimeSpan? retryDelay = null,
        CancellationToken cancellationToken = default)
    {
        var factory = CreateConnectionFactory(options);
        var delay = retryDelay ?? TimeSpan.FromSeconds(3);
        var attempt = 0;

        while (!cancellationToken.IsCancellationRequested)
        {
            attempt++;
            try
            {
                var connection = string.IsNullOrWhiteSpace(clientProvidedName)
                    ? factory.CreateConnection()
                    : factory.CreateConnection(clientProvidedName);

                logger.LogInformation(
                    "Connected to RabbitMQ at {Host}:{Port}",
                    options.HostName,
                    options.Port);
                return connection;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                if (maxAttempts.HasValue && attempt >= maxAttempts.Value)
                {
                    logger.LogError(
                        ex,
                        "Unable to connect to RabbitMQ at {Host}:{Port} after {Attempts} attempts.",
                        options.HostName,
                        options.Port,
                        attempt);
                    throw;
                }

                logger.LogWarning(
                    ex,
                    "Unable to connect to RabbitMQ at {Host}:{Port} (attempt {Attempt}). Retrying in {DelaySeconds}s...",
                    options.HostName,
                    options.Port,
                    attempt,
                    delay.TotalSeconds);
                cancellationToken.WaitHandle.WaitOne(delay);
            }
        }

        throw new OperationCanceledException(cancellationToken);
    }

    public static async Task<IConnection> ConnectWithRetryAsync(
        RabbitMqOptions options,
        ILogger logger,
        string? clientProvidedName = null,
        int? maxAttempts = null,
        TimeSpan? retryDelay = null,
        CancellationToken cancellationToken = default)
    {
        var factory = CreateConnectionFactory(options);
        var delay = retryDelay ?? TimeSpan.FromSeconds(3);
        var attempt = 0;

        while (!cancellationToken.IsCancellationRequested)
        {
            attempt++;
            try
            {
                var connection = await Task.Run(
                    () => string.IsNullOrWhiteSpace(clientProvidedName)
                        ? factory.CreateConnection()
                        : factory.CreateConnection(clientProvidedName),
                    cancellationToken);

                logger.LogInformation(
                    "Connected to RabbitMQ at {Host}:{Port}",
                    options.HostName,
                    options.Port);
                return connection;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                if (maxAttempts.HasValue && attempt >= maxAttempts.Value)
                {
                    logger.LogError(
                        ex,
                        "Unable to connect to RabbitMQ at {Host}:{Port} after {Attempts} attempts.",
                        options.HostName,
                        options.Port,
                        attempt);
                    throw;
                }

                logger.LogWarning(
                    ex,
                    "Unable to connect to RabbitMQ at {Host}:{Port} (attempt {Attempt}). Retrying in {DelaySeconds}s...",
                    options.HostName,
                    options.Port,
                    attempt,
                    delay.TotalSeconds);
                await Task.Delay(delay, cancellationToken);
            }
        }

        throw new OperationCanceledException(cancellationToken);
    }

    private static ConnectionFactory CreateConnectionFactory(RabbitMqOptions options) => new()
    {
        HostName = options.HostName,
        Port = options.Port,
        UserName = options.UserName,
        Password = options.Password,
        VirtualHost = options.VirtualHost,
        DispatchConsumersAsync = true,
        AutomaticRecoveryEnabled = true,
        TopologyRecoveryEnabled = true,
        NetworkRecoveryInterval = TimeSpan.FromSeconds(5),
        RequestedHeartbeat = TimeSpan.FromSeconds(30)
    };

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

        channel.ExchangeDeclare(
            exchange: RabbitMqTopology.OrderDeadLetterExchange,
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false,
            arguments: null);

        channel.QueueDeclare(
            queue: RabbitMqTopology.OrderProcessDeadLetterQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null);

        channel.QueueBind(
            queue: RabbitMqTopology.OrderProcessDeadLetterQueue,
            exchange: RabbitMqTopology.OrderDeadLetterExchange,
            routingKey: RabbitMqTopology.OrderProcessDeadLetterRoutingKey);
    }

    public static void PublishJson<T>(
        IModel channel,
        string exchange,
        string routingKey,
        T payload,
        string? correlationId = null)
    {
        var json = JsonSerializer.Serialize(payload, JsonOptions);
        PublishRawJson(channel, exchange, routingKey, json, correlationId);
    }

    public static void PublishRawJson(
        IModel channel,
        string exchange,
        string routingKey,
        string json,
        string? correlationId = null)
    {
        var body = Encoding.UTF8.GetBytes(json);

        var properties = channel.CreateBasicProperties();
        properties.Persistent = true;
        properties.ContentType = "application/json";
        if (!string.IsNullOrWhiteSpace(correlationId))
        {
            properties.CorrelationId = correlationId;
        }

        channel.BasicPublish(
            exchange: exchange,
            routingKey: routingKey,
            basicProperties: properties,
            body: body);
    }

    public static void PublishDeadLetter(
        IModel channel,
        ReadOnlyMemory<byte> rawBody,
        string failureReason,
        string? workerId = null,
        string? correlationId = null)
    {
        var properties = channel.CreateBasicProperties();
        properties.Persistent = true;
        properties.ContentType = "application/json";
        if (!string.IsNullOrWhiteSpace(correlationId))
        {
            properties.CorrelationId = correlationId;
        }

        properties.Headers = new Dictionary<string, object>
        {
            ["x-failure-reason"] = Encoding.UTF8.GetBytes(failureReason),
            ["x-original-queue"] = Encoding.UTF8.GetBytes(RabbitMqTopology.OrderProcessQueue),
            ["x-failed-at"] = Encoding.UTF8.GetBytes(DateTime.UtcNow.ToString("O"))
        };

        if (!string.IsNullOrWhiteSpace(workerId))
        {
            properties.Headers["x-worker-id"] = Encoding.UTF8.GetBytes(workerId);
        }

        channel.BasicPublish(
            exchange: RabbitMqTopology.OrderDeadLetterExchange,
            routingKey: RabbitMqTopology.OrderProcessDeadLetterRoutingKey,
            basicProperties: properties,
            body: rawBody);
    }

    public static T? DeserializeJson<T>(ReadOnlyMemory<byte> body)
    {
        var json = Encoding.UTF8.GetString(body.Span);
        return JsonSerializer.Deserialize<T>(json, JsonOptions);
    }
}
