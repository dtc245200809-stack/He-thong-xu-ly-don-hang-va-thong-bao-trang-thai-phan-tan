using Microsoft.EntityFrameworkCore;
using OrderApi.Messaging;
using Shared.Data;
using Shared.Messaging;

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
              .AllowAnyHeader());
});

var connectionString = builder.Configuration.GetConnectionString("OrderDb")
    ?? throw new InvalidOperationException("ConnectionStrings:OrderDb is not configured.");

builder.Services.AddDbContext<OrderDbContext>(options =>
    options.UseNpgsql(connectionString));

builder.Services.Configure<RabbitMqOptions>(
    builder.Configuration.GetSection(RabbitMqOptions.SectionName));

builder.Services.AddSingleton<IOrderMessagePublisher, OrderMessagePublisher>();

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
    var logger = scope.ServiceProvider.GetRequiredService<ILogger<Program>>();
    await OrderDbContext.EnsureCreatedWithRetryAsync(db, logger);
}

app.UseSwagger();
app.UseSwaggerUI();

app.UseCors();

app.MapGet("/health", () => Results.Ok(new { service = "OrderApi", status = "Healthy", timestamp = DateTime.UtcNow }));
app.MapControllers();

app.Run();
