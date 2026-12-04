using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using OrderApi.Messaging;
using Shared.Contracts;
using Shared.Entities;

namespace OrderApi.Controllers;

[ApiController]
[Authorize(Roles = UserRoles.Admin)]
[Route("dlq")]
public class DlqController : ControllerBase
{
    private readonly IDeadLetterService _dlqService;
    private readonly ILogger<DlqController> _logger;

    public DlqController(IDeadLetterService dlqService, ILogger<DlqController> logger)
    {
        _dlqService = dlqService;
        _logger = logger;
    }

    /// <summary>
    /// Xem danh sách message đang nằm trong Dead-Letter Queue (order.process.dlq).
    /// </summary>
    [HttpGet]
    [ProducesResponseType(typeof(List<DeadLetterMessageInfo>), StatusCodes.Status200OK)]
    public async Task<ActionResult<List<DeadLetterMessageInfo>>> GetDeadLetters(
        [FromQuery] int maxCount = 20,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var items = await _dlqService.PeekDeadLettersAsync(Math.Clamp(maxCount, 1, 100), cancellationToken);
            return Ok(items);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Unable to inspect Dead-Letter Queue.");
            return StatusCode(StatusCodes.Status503ServiceUnavailable, new { message = $"RabbitMQ DLQ unavailable: {ex.Message}" });
        }
    }

    /// <summary>
    /// Đẩy lại các message hợp lệ từ Dead-Letter Queue về queue xử lý chính.
    /// </summary>
    [HttpPost("replay")]
    public async Task<IActionResult> ReplayDeadLetters(CancellationToken cancellationToken = default)
    {
        try
        {
            var replayed = await _dlqService.ReplayDeadLettersAsync(cancellationToken);
            return Ok(new { replayed });
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Unable to replay Dead-Letter Queue.");
            return StatusCode(StatusCodes.Status503ServiceUnavailable, new { message = $"RabbitMQ DLQ unavailable: {ex.Message}" });
        }
    }

    /// <summary>
    /// Gửi một poison message mô phỏng vào queue để kiểm thử cơ chế đẩy sang DLQ.
    /// </summary>
    [HttpPost("simulate")]
    public async Task<IActionResult> SimulatePoisonMessage(CancellationToken cancellationToken = default)
    {
        try
        {
            await _dlqService.PublishPoisonTestAsync(cancellationToken);
            return Accepted(new { message = "Poison test message queued; worker will route it to DLQ." });
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Unable to publish poison test message.");
            return StatusCode(StatusCodes.Status503ServiceUnavailable, new { message = $"RabbitMQ unavailable: {ex.Message}" });
        }
    }
}
