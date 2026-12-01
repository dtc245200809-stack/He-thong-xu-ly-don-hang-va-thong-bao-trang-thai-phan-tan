using System.Net.Http.Json;
using Microsoft.AspNetCore.SignalR.Client;
using Shared.Contracts;

var orderApiBaseUrl = Environment.GetEnvironmentVariable("ORDER_API_URL") ?? "http://localhost:5001";
var notificationHubUrl = Environment.GetEnvironmentVariable("NOTIFICATION_HUB_URL") ?? "http://localhost:5002/hubs/orders";

Console.WriteLine("=== Distributed Order System - C# Console Client ===");
Console.WriteLine($"Order API:        {orderApiBaseUrl}");
Console.WriteLine($"Notification Hub: {notificationHubUrl}");

await using var hubConnection = new HubConnectionBuilder()
    .WithUrl(notificationHubUrl)
    .WithAutomaticReconnect()
    .Build();

hubConnection.On<OrderStatusChangedEvent>("OrderStatusChanged", evt =>
{
    Console.ForegroundColor = evt.NewStatus switch
    {
        "Pending" => ConsoleColor.Yellow,
        "Processing" => ConsoleColor.Cyan,
        "Completed" => ConsoleColor.Green,
        "Failed" => ConsoleColor.Red,
        _ => ConsoleColor.White
    };
    Console.WriteLine(
        $"\n[SIGNALR {evt.OccurredAt:HH:mm:ss}] Order {evt.OrderId} ({evt.CustomerName}): {evt.PreviousStatus} -> {evt.NewStatus} | {evt.Note}");
    Console.ResetColor();
});

try
{
    await hubConnection.StartAsync();
    Console.WriteLine("Connected to SignalR Notification Hub.");
}
catch (Exception ex)
{
    Console.WriteLine($"Warning: Could not connect to SignalR Hub ({ex.Message}). API calls still work.");
}

using var http = new HttpClient { BaseAddress = new Uri(orderApiBaseUrl) };

while (true)
{
    Console.WriteLine();
    Console.WriteLine("Menu:");
    Console.WriteLine("  1. Create sample order (will Complete)");
    Console.WriteLine("  2. Create invalid order (will Fail - qty > 100)");
    Console.WriteLine("  3. Create custom order");
    Console.WriteLine("  4. List all orders (GET /orders)");
    Console.WriteLine("  5. Get order detail by ID (GET /orders/{id})");
    Console.WriteLine("  0. Exit");
    Console.Write("Select: ");

    var choice = Console.ReadLine()?.Trim();
    if (choice == "0")
    {
        break;
    }

    try
    {
        switch (choice)
        {
            case "1":
                await CreateOrderAsync(http, new CreateOrderRequest(
                    CustomerName: "Nguyen Van A",
                    CustomerEmail: "vana@example.com",
                    Items: [new CreateOrderItemRequest("Mechanical Keyboard", 2, 1_500_000m)]
                ));
                break;

            case "2":
                await CreateOrderAsync(http, new CreateOrderRequest(
                    CustomerName: "Tran Thi B",
                    CustomerEmail: "thib@example.com",
                    Items: [new CreateOrderItemRequest("Limited GPU", 150, 20_000_000m)]
                ));
                break;

            case "3":
                Console.Write("Customer name: ");
                var customer = Console.ReadLine() ?? "Guest";
                Console.Write("Product name: ");
                var product = Console.ReadLine() ?? "Sample Product";
                Console.Write("Quantity: ");
                var qty = int.TryParse(Console.ReadLine(), out var parsedQty) ? parsedQty : 1;
                Console.Write("Unit price: ");
                var price = decimal.TryParse(Console.ReadLine(), out var parsedPrice) ? parsedPrice : 100_000m;

                await CreateOrderAsync(http, new CreateOrderRequest(
                    CustomerName: customer,
                    CustomerEmail: null,
                    Items: [new CreateOrderItemRequest(product, qty, price)]
                ));
                break;

            case "4":
                var orders = await http.GetFromJsonAsync<List<OrderResponse>>("/orders") ?? [];
                Console.WriteLine($"\nTotal orders: {orders.Count}");
                foreach (var o in orders)
                {
                    Console.WriteLine($"- {o.Id} | {o.CustomerName} | {o.Status} | {o.TotalAmount:N0} | {o.CreatedAt:yyyy-MM-dd HH:mm:ss}");
                }
                break;

            case "5":
                Console.Write("Order ID: ");
                var idText = Console.ReadLine()?.Trim();
                var resp = await http.GetAsync($"/orders/{idText}");
                if (!resp.IsSuccessStatusCode)
                {
                    Console.WriteLine($"Error {(int)resp.StatusCode}: {await resp.Content.ReadAsStringAsync()}");
                }
                else
                {
                    var detail = await resp.Content.ReadFromJsonAsync<OrderResponse>();
                    if (detail is not null)
                    {
                        Console.WriteLine($"\nOrder {detail.Id} | {detail.CustomerName} | Status: {detail.Status}");
                        Console.WriteLine($"Note: {detail.StatusNote}");
                        foreach (var item in detail.Items)
                        {
                            Console.WriteLine($"  * {item.ProductName} x{item.Quantity} @ {item.UnitPrice:N0} = {item.Subtotal:N0}");
                        }
                    }
                }
                break;

            default:
                Console.WriteLine("Invalid choice.");
                break;
        }
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Request error: {ex.Message}");
    }
}

static async Task CreateOrderAsync(HttpClient http, CreateOrderRequest request)
{
    var response = await http.PostAsJsonAsync("/orders", request);
    if (!response.IsSuccessStatusCode)
    {
        Console.WriteLine($"Failed ({(int)response.StatusCode}): {await response.Content.ReadAsStringAsync()}");
        return;
    }

    var created = await response.Content.ReadFromJsonAsync<OrderResponse>();
    Console.WriteLine($"Created order {created?.Id} with initial status '{created?.Status}'. Watch SignalR output for updates...");
}
