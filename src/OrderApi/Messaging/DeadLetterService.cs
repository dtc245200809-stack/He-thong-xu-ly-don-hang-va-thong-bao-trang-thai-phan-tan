using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using Shared.Contracts;
using Shared.Messaging;

namespace OrderApi.Messaging;

public interface IDeadLetterService
{
    Task<List<DeadLetterMessageInfo>> PeekDeadLettersAsync(int maxCount = 20, CancellationToken cancellationToken = default);
    Task<int> ReplayDeadLettersAsync(CancellationToken cancellationToken = default);
    Task PublishPoisonTestAsync(CancellationToken cancellationToken = default);
}

public sealed class DeadLetterService : IDeadLetterService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private readonly RabbitMqOptions _options;
    private readonly ILogger<DeadLetterService> _logger;

    public DeadLetterService(IOptions<RabbitMqOptions> options, ILogger<DeadLetterService> logger)
    {
        _options = options.Value;
        _logger = logger;
    }

    public Task<List<DeadLetterMessageInfo>> PeekDeadLettersAsync(int maxCount = 20, CancellationToken cancellationToken = default)
    {
        return Task.Run(() =>
        {
            var results = new List<DeadLetterMessageInfo>();
            using var connection = RabbitMqHelper.ConnectWithRetry(
                _options,
                _logger,
                clientProvidedName: "OrderApi-DLQ-Peek",
                maxAttempts: 2,
                retryDelay: TimeSpan.FromSeconds(1),
                cancellationToken: cancellationToken);
            using var channel = connection.CreateModel();
            RabbitMqHelper.DeclareTopology(channel);

            var deliveryTags = new List<ulong>();
            for (var i = 0; i < maxCount; i++)
            {
                var result = channel.BasicGet(RabbitMqTopology.OrderProcessDeadLetterQueue, autoAck: false);
                if (result is null)
                {
                    break;
                }

                deliveryTags.Add(result.DeliveryTag);
                results.Add(ParseDeadLetter(result));
            }

            // Requeue all peeked messages so they remain in DLQ
            foreach (var tag in deliveryTags)
            {
                channel.BasicNack(tag, multiple: false, requeue: true);
            }

            return results;
        }, cancellationToken);
    }

    public Task<int> ReplayDeadLettersAsync(CancellationToken cancellationToken = default)
    {
        return Task.Run(() =>
        {
            var replayed = 0;
            using var connection = RabbitMqHelper.ConnectWithRetry(
                _options,
                _logger,
                clientProvidedName: "OrderApi-DLQ-Replay",
                maxAttempts: 2,
                retryDelay: TimeSpan.FromSeconds(1),
                cancellationToken: cancellationToken);
            using var channel = connection.CreateModel();
            RabbitMqHelper.DeclareTopology(channel);

            while (!cancellationToken.IsCancellationRequested)
            {
                var result = channel.BasicGet(RabbitMqTopology.OrderProcessDeadLetterQueue, autoAck: false);
                if (result is null)
                {
                    break;
                }

                var rawJson = Encoding.UTF8.GetString(result.Body.Span);
                ProcessOrderMessage? parsed = null;
                try
                {
                    parsed = JsonSerializer.Deserialize<ProcessOrderMessage>(rawJson, JsonOptions);
                }
                catch
                {
                    // Poison/non-JSON payload; discard on replay or skip if unrecoverable
                }

                if (parsed is not null && parsed.OrderId != Guid.Empty)
                {
                    RabbitMqHelper.PublishJson(
                        channel,
                        exchange: string.Empty,
                        routingKey: RabbitMqTopology.OrderProcessQueue,
                        payload: parsed,
                        correlationId: parsed.CorrelationId);
                    replayed++;
                }

                channel.BasicAck(result.DeliveryTag, multiple: false);
            }

            _logger.LogInformation("Replayed {Count} valid messages from DLQ to {Queue}", replayed, RabbitMqTopology.OrderProcessQueue);
            return replayed;
        }, cancellationToken);
    }

    public Task PublishPoisonTestAsync(CancellationToken cancellationToken = default)
    {
        return Task.Run(() =>
        {
            using var connection = RabbitMqHelper.ConnectWithRetry(
                _options,
                _logger,
                clientProvidedName: "OrderApi-DLQ-PoisonTest",
                maxAttempts: 2,
                retryDelay: TimeSpan.FromSeconds(1),
                cancellationToken: cancellationToken);
            using var channel = connection.CreateModel();
            RabbitMqHelper.DeclareTopology(channel);

            var poisonPayload = "{\"poisonTest\":true,\"reason\":\"Simulated malformed message for DLQ demo\"}";
            RabbitMqHelper.PublishRawJson(
                channel,
                exchange: string.Empty,
                routingKey: RabbitMqTopology.OrderProcessQueue,
                json: poisonPayload,
                correlationId: $"dlq-test-{Guid.NewGuid():N}"[..20]);
        }, cancellationToken);
    }

    private static DeadLetterMessageInfo ParseDeadLetter(BasicGetResult result)
    {
        var rawJson = Encoding.UTF8.GetString(result.Body.Span);
        string? orderId = null;
        string? customerName = null;

        try
        {
            using var doc = JsonDocument.Parse(rawJson);
            if (doc.RootElement.TryGetProperty("orderId", out var idEl))
            {
                orderId = idEl.ToString();
            }
            if (doc.RootElement.TryGetProperty("customerName", out var custEl))
            {
                customerName = custEl.GetString();
            }
        }
        catch
        {
            // Keep raw payload as-is
        }

        return new DeadLetterMessageInfo(
            OrderId: orderId,
            CustomerName: customerName,
            FailureReason: ReadHeaderString(result.BasicProperties?.Headers, "x-failure-reason"),
            WorkerId: ReadHeaderString(result.BasicProperties?.Headers, "x-worker-id"),
            CorrelationId: result.BasicProperties?.CorrelationId,
            FailedAt: ReadHeaderString(result.BasicProperties?.Headers, "x-failed-at"),
            RawPayload: rawJson);
    }

    private static string? ReadHeaderString(IDictionary<string, object>? headers, string key)
    {
        if (headers is null || !headers.TryGetValue(key, out var val) || val is null)
        {
            return null;
        }

        return val switch
        {
            byte[] bytes => Encoding.UTF8.GetString(bytes),
            ReadOnlyMemory<byte> mem => Encoding.UTF8.GetString(mem.Span),
            _ => val.ToString()
        };
    }
}
