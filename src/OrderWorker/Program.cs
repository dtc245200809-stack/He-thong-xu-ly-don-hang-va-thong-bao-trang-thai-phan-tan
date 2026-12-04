using System.Text;
using Microsoft.EntityFrameworkCore;
using OrderWorker;
using Shared.Data;
using Shared.Logging;
using Shared.Messaging;

ConfigureUtf8Console();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.AddDailyFileLogger("OrderWorker");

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
builder.Services.Configure<WorkerOptions>(
    builder.Configuration.GetSection(WorkerOptions.SectionName));

builder.Services.AddSingleton<OrderProcessingWorker>();
builder.Services.AddSingleton<IOrderStatusEventPublisher>(sp => sp.GetRequiredService<OrderProcessingWorker>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<OrderProcessingWorker>());
builder.Services.AddScoped<IOrderProcessor, OrderProcessor>();

var host = builder.Build();
await host.RunAsync();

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
