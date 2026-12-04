using System.Text;
using System.Threading.RateLimiting;
using Microsoft.AspNetCore.RateLimiting;
using Microsoft.EntityFrameworkCore;
using OrderApi.Messaging;
using Shared.Data;
using Shared.Messaging;

ConfigureUtf8Console();

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new()
    {
        Title = "Order API",
        Version = "v1",
        Description = "Distributed Order Processing System - Order API"
    });
});

builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
        policy.AllowAnyOrigin()
              .AllowAnyMethod()
              .AllowAnyHeader()
              .WithExposedHeaders(
                  "X-Total-Count",
                  "X-Page",
                  "X-Page-Size",
                  "X-Total-Pages",
                  "X-Correlation-ID",
                  "X-Idempotent-Replay"));
});

builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    options.AddFixedWindowLimiter("orders-write", limiter =>
    {
        limiter.PermitLimit = 120;
        limiter.Window = TimeSpan.FromMinutes(1);
        limiter.QueueLimit = 10;
        limiter.QueueProcessingOrder = QueueProcessingOrder.OldestFirst;
    });
});

var connectionString = builder.Configuration.GetConnectionString("OrderDb")
    ?? throw new InvalidOperationException("ConnectionStrings:OrderDb is not configured.");

builder.Services.AddDbContext<OrderDbContext>(options =>
    options.UseNpgsql(connectionString, npgsql =>
        npgsql.EnableRetryOnFailure(
            maxRetryCount: 5,
            maxRetryDelay: TimeSpan.FromSeconds(5),
            errorCodesToAdd: null)));

builder.Services.Configure<RabbitMqOptions>(
    builder.Configuration.GetSection(RabbitMqOptions.SectionName));

builder.Services.AddSingleton<IOrderMessagePublisher, OrderMessagePublisher>();
builder.Services.AddSingleton<IDeadLetterService, DeadLetterService>();
builder.Services.AddHostedService<OutboxRelayService>();

var app = builder.Build();

using (var startupCts = new CancellationTokenSource())
{
    ConsoleCancelEventHandler cancelHandler = (_, e) =>
    {
        e.Cancel = true;
        startupCts.Cancel();
    };

    Console.CancelKeyPress += cancelHandler;
    try
    {
        using var scope = app.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
        var logger = scope.ServiceProvider.GetRequiredService<ILogger<Program>>();
        await OrderDbContext.EnsureCreatedWithRetryAsync(db, logger, startupCts.Token);
    }
    catch (OperationCanceledException) when (startupCts.IsCancellationRequested)
    {
        return;
    }
    finally
    {
        Console.CancelKeyPress -= cancelHandler;
    }
}

app.UseSwagger();
app.UseSwaggerUI();

app.UseCors();
app.UseRateLimiter();

app.Use(async (context, next) =>
{
    var correlationId = context.Request.Headers["X-Correlation-ID"].FirstOrDefault();
    if (string.IsNullOrWhiteSpace(correlationId))
    {
        correlationId = Guid.NewGuid().ToString("N")[..12];
        context.Request.Headers["X-Correlation-ID"] = correlationId;
    }

    context.Response.Headers["X-Correlation-ID"] = correlationId;
    await next();
});

app.MapGet("/health", async (OrderDbContext db, CancellationToken cancellationToken) =>
{
    var dbConnected = false;
    try
    {
        dbConnected = await db.Database.CanConnectAsync(cancellationToken);
    }
    catch
    {
        dbConnected = false;
    }

    var payload = new
    {
        service = "OrderApi",
        status = dbConnected ? "Healthy" : "Degraded",
        database = dbConnected ? "Connected" : "Disconnected",
        timestamp = DateTime.UtcNow
    };

    return dbConnected
        ? Results.Ok(payload)
        : Results.Json(payload, statusCode: StatusCodes.Status503ServiceUnavailable);
});

app.MapControllers();

app.Run();

static void ConfigureUtf8Console()
{
    try
    {
        Console.InputEncoding = Encoding.UTF8;
        Console.OutputEncoding = Encoding.UTF8;
    }
    catch (IOException)
    {
        // Ignore when running without an attached console (e.g., redirected streams or tests).
    }
}

public partial class Program
{
}
