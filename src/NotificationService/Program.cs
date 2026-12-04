using System.Text;
using NotificationService.Hubs;
using NotificationService.Services;
using Shared.Messaging;

try
{
    Console.InputEncoding = Encoding.UTF8;
    Console.OutputEncoding = Encoding.UTF8;
}
catch
{
    // Ignore when console stream is redirected or unavailable
}

var builder = WebApplication.CreateBuilder(args);

var hasExplicitUrls =
    !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("ASPNETCORE_URLS")) ||
    !string.IsNullOrWhiteSpace(builder.Configuration["urls"]) ||
    args.Any(a => a.StartsWith("--urls", StringComparison.OrdinalIgnoreCase));

if (!hasExplicitUrls)
{
    builder.WebHost.UseUrls("http://localhost:5002");
}

builder.Services.AddSignalR();

builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
        policy.SetIsOriginAllowed(_ => true)
              .AllowAnyMethod()
              .AllowAnyHeader()
              .AllowCredentials());
});

builder.Services.Configure<RabbitMqOptions>(
    builder.Configuration.GetSection(RabbitMqOptions.SectionName));

builder.Services.AddSingleton<OrderStatusEventConsumer>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<OrderStatusEventConsumer>());

var app = builder.Build();

app.UseCors();
app.UseDefaultFiles();
app.UseStaticFiles();

var publicOrderApiUrl = (builder.Configuration["OrderApi:PublicUrl"] ?? "http://localhost:5001").TrimEnd('/');

app.MapGet("/health", (OrderStatusEventConsumer consumer) => Results.Ok(new
{
    service = "NotificationService",
    status = "Healthy",
    rabbitMqConnected = consumer.IsConnected,
    messagesBroadcasted = consumer.MessagesBroadcasted,
    lastConnectedAt = consumer.LastConnectedAt,
    lastError = consumer.IsConnected ? null : consumer.LastError,
    timestamp = DateTime.UtcNow
}));

app.MapGet("/config", () => Results.Ok(new
{
    orderApiUrl = publicOrderApiUrl,
    hubPath = "/hubs/orders"
}));

app.MapHub<OrderNotificationHub>("/hubs/orders");

app.Run();

public partial class Program;
