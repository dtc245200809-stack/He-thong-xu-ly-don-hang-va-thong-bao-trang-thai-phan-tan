using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Shared.Contracts;
using Shared.Data;

namespace OrderApi.Messaging;

/// <summary>
/// Background relay that dispatches any pending OutboxMessages to RabbitMQ for guaranteed at-least-once delivery.
/// </summary>
public sealed class OutboxRelayService : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IOrderMessagePublisher _publisher;
    private readonly ILogger<OutboxRelayService> _logger;

    public OutboxRelayService(
        IServiceScopeFactory scopeFactory,
        IOrderMessagePublisher publisher,
        ILogger<OutboxRelayService> logger)
    {
        _scopeFactory = scopeFactory;
        _publisher = publisher;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await DispatchPendingAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Outbox relay iteration encountered an error.");
            }

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    public async Task<int> DispatchPendingAsync(CancellationToken cancellationToken = default)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();

        // Only relay messages older than 5 seconds so immediate dispatch in controllers does not race with the relay.
        var staleCutoff = DateTime.UtcNow.AddSeconds(-5);
        var pending = await db.OutboxMessages
            .Where(m => m.ProcessedAt == null && m.CreatedAt <= staleCutoff && m.RetryCount < 10)
            .OrderBy(m => m.CreatedAt)
            .Take(20)
            .ToListAsync(cancellationToken);

        if (pending.Count == 0)
        {
            return 0;
        }

        var dispatched = 0;
        foreach (var item in pending)
        {
            try
            {
                switch (item.MessageType)
                {
                    case nameof(ProcessOrderMessage):
                        var processMsg = JsonSerializer.Deserialize<ProcessOrderMessage>(item.PayloadJson, JsonOptions);
                        if (processMsg is not null)
                        {
                            _publisher.PublishOrderToProcess(processMsg);
                        }
                        break;

                    case nameof(OrderStatusChangedEvent):
                        var statusEvt = JsonSerializer.Deserialize<OrderStatusChangedEvent>(item.PayloadJson, JsonOptions);
                        if (statusEvt is not null)
                        {
                            _publisher.PublishStatusChanged(statusEvt);
                        }
                        break;
                }

                item.ProcessedAt = DateTime.UtcNow;
                item.LastError = null;
                dispatched++;
            }
            catch (Exception ex)
            {
                item.RetryCount++;
                item.LastError = ex.Message.Length > 480 ? ex.Message[..480] : ex.Message;
                _logger.LogWarning(
                    ex,
                    "Outbox relay failed for message {OutboxId} ({MessageType}), retry {RetryCount}",
                    item.Id,
                    item.MessageType,
                    item.RetryCount);
            }
        }

        await db.SaveChangesAsync(cancellationToken);
        return dispatched;
    }
}
