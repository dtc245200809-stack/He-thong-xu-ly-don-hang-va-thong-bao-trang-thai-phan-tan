using System.Globalization;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using Microsoft.AspNetCore.SignalR.Client;
using Shared.Contracts;

try
{
    Console.InputEncoding = Encoding.UTF8;
    Console.OutputEncoding = Encoding.UTF8;
}
catch
{
    // Ignore when console handle is redirected in non-interactive hosts
}

var (orderApiBaseUrl, notificationHubUrl, showHelp) = ParseArguments(args);
if (showHelp)
{
    PrintUsage();
    return;
}

using var shutdownCts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    shutdownCts.Cancel();
};

var consoleLock = new object();
var recentOrders = new List<OrderResponse>();
var subState = new SubscriptionState();

void WriteColored(string text, ConsoleColor color, bool newLine = true)
{
    lock (consoleLock)
    {
        var previous = Console.ForegroundColor;
        Console.ForegroundColor = color;
        if (newLine) Console.WriteLine(text);
        else Console.Write(text);
        Console.ForegroundColor = previous;
    }
}

void WriteLineSafe(string text = "")
{
    lock (consoleLock)
    {
        Console.WriteLine(text);
    }
}

WriteColored("=================================================================", ConsoleColor.Cyan);
WriteColored("  HỆ THỐNG XỬ LÝ ĐƠN HÀNG PHÂN TÁN - WINDOWS CONSOLE CLIENT", ConsoleColor.Cyan);
WriteColored("=================================================================", ConsoleColor.Cyan);
WriteLineSafe($"Order API:        {orderApiBaseUrl}");
WriteLineSafe($"Notification Hub: {notificationHubUrl}");

await using var hubConnection = new HubConnectionBuilder()
    .WithUrl(notificationHubUrl)
    .WithAutomaticReconnect(new ForeverRetryPolicy())
    .Build();

hubConnection.On<OrderStatusChangedEvent>("OrderStatusChanged", evt =>
{
    PrintSignalREvent(evt, isGroupEvent: false);
});

hubConnection.On<OrderStatusChangedEvent>("SubscribedOrderStatusChanged", evt =>
{
    PrintSignalREvent(evt, isGroupEvent: true);
});

hubConnection.Reconnecting += error =>
{
    WriteColored($"\n[SIGNALR] Mất kết nối ({error?.Message ?? "tạm thời"}). Đang tự động kết nối lại...", ConsoleColor.Yellow);
    return Task.CompletedTask;
};

hubConnection.Reconnected += async connectionId =>
{
    WriteColored($"\n[SIGNALR] Đã kết nối lại thành công (ConnectionId: {connectionId}).", ConsoleColor.Green);
    var orderToResubscribe = Volatile.Read(ref subState.OrderId);
    if (!string.IsNullOrWhiteSpace(orderToResubscribe))
    {
        try
        {
            await hubConnection.InvokeAsync("SubscribeToOrder", orderToResubscribe, shutdownCts.Token);
            WriteColored($"[SIGNALR] Đã tự động đăng ký lại theo dõi đơn {orderToResubscribe}.", ConsoleColor.DarkCyan);
        }
        catch
        {
            // Ignore transient resubscribe error
        }
    }
};

hubConnection.Closed += error =>
{
    if (!shutdownCts.IsCancellationRequested)
    {
        WriteColored($"\n[SIGNALR] Kết nối đã đóng: {error?.Message ?? "Ngắt kết nối"}.", ConsoleColor.Red);
    }
    return Task.CompletedTask;
};

var signalRConnected = await TryStartSignalRAsync(hubConnection, shutdownCts.Token);
Task? backgroundConnectTask = null;
if (!signalRConnected)
{
    WriteColored(
        "Cảnh báo: Chưa kết nối được Notification Hub. Các lệnh REST API vẫn hoạt động và client sẽ tự động kết nối SignalR ở nền.",
        ConsoleColor.Yellow);
    backgroundConnectTask = ConnectSignalRInBackgroundAsync(hubConnection, shutdownCts.Token);
}

using var http = new HttpClient
{
    BaseAddress = new Uri(orderApiBaseUrl + "/"),
    Timeout = TimeSpan.FromSeconds(15)
};

AuthResponse? currentSession = null;
await LoginInteractiveAsync(allowSkip: true);

while (!shutdownCts.IsCancellationRequested)
{
    PrintMenu();
    var choice = ReadInput("Chọn chức năng: ");
    if (choice is null || choice == "0")
    {
        break;
    }

    try
    {
        switch (choice)
        {
            case "1":
                await CreateOrderAndSubscribeAsync(new CreateOrderRequest(
                    CustomerName: "Nguyễn Văn An",
                    CustomerEmail: "nguyenvanan@example.com",
                    Items:
                    [
                        new CreateOrderItemRequest("Bàn phím cơ Keychron K8", 2, 2_150_000m),
                        new CreateOrderItemRequest("Chuột không dây Logitech MX", 1, 1_850_000m)
                    ]));
                break;

            case "2":
                await CreateOrderAndSubscribeAsync(new CreateOrderRequest(
                    CustomerName: "Trần Thị Bình",
                    CustomerEmail: "tranthibinh@example.com",
                    Items:
                    [
                        new CreateOrderItemRequest("Card đồ họa RTX 5090 (Vượt tồn kho)", 150, 45_000_000m)
                    ]));
                break;

            case "3":
                await CreateCustomOrderInteractiveAsync();
                break;

            case "4":
                await ListOrdersInteractiveAsync();
                break;

            case "5":
                await ViewOrderDetailInteractiveAsync();
                break;

            case "6":
                await WatchLiveNotificationsAsync();
                break;

            case "7":
                await CheckSystemHealthAsync();
                break;

            case "8":
                await CancelOrRetryOrderInteractiveAsync();
                break;

            case "9":
                await ShowMetricsAsync();
                break;

            case "10":
                await DeleteOrderInteractiveAsync();
                break;

            case "11":
                await LoginInteractiveAsync(allowSkip: false);
                break;

            default:
                WriteColored("Lựa chọn không hợp lệ. Vui lòng chọn từ 0 đến 11.", ConsoleColor.Yellow);
                break;
        }
    }
    catch (OperationCanceledException) when (shutdownCts.IsCancellationRequested)
    {
        break;
    }
    catch (Exception ex)
    {
        WriteColored($"Lỗi thực thi yêu cầu: {ex.Message}", ConsoleColor.Red);
    }
}

shutdownCts.Cancel();
if (backgroundConnectTask is not null)
{
    try { await backgroundConnectTask; } catch { }
}

WriteColored("\nĐang thoát OrderClient. Tạm biệt!", ConsoleColor.Cyan);
return;

void PrintMenu()
{
    var userLabel = currentSession is null
        ? "Chưa đăng nhập"
        : $"{currentSession.User.Username} ({currentSession.User.Role})";
    WriteLineSafe();
    WriteColored($"--- MENU CHÍNH [SignalR: {FormatHubState(hubConnection.State)} | User: {userLabel}] ---", ConsoleColor.White);
    WriteLineSafe("  1. Tạo đơn hàng hợp lệ mẫu (Pending -> Processing -> Completed)");
    WriteLineSafe("  2. Tạo đơn hàng lỗi mẫu (SL > 100 -> Failed)");
    WriteLineSafe("  3. Tạo đơn hàng tùy chỉnh (hỗ trợ nhiều sản phẩm)");
    WriteLineSafe("  4. Xem danh sách đơn hàng (GET /orders)");
    WriteLineSafe("  5. Xem chi tiết đơn hàng theo ID (GET /orders/{id})");
    WriteLineSafe("  6. Theo dõi thông báo thời gian thực (Live Watch SignalR)");
    WriteLineSafe("  7. Kiểm tra trạng thái dịch vụ (Health & SignalR)");
    WriteLineSafe("  8. Hủy đơn Pending hoặc Chạy lại đơn Failed/Cancelled");
    WriteLineSafe("  9. Xem thống kê hiệu năng hệ thống (GET /orders/metrics)");
    WriteLineSafe(" 10. Xóa đơn hàng (DELETE /orders/{id})");
    WriteLineSafe(" 11. Đăng nhập / Đăng ký / Đổi tài khoản (JWT)");
    WriteLineSafe("  0. Thoát");
}

string? ReadInput(string prompt)
{
    lock (consoleLock)
    {
        Console.Write(prompt);
    }

    var line = Console.ReadLine();
    return line?.Trim();
}

void PrintSignalREvent(OrderStatusChangedEvent evt, bool isGroupEvent)
{
    var color = GetStatusColor(evt.NewStatus);
    var localTime = evt.OccurredAt.ToLocalTime();
    var tag = isGroupEvent ? "SIGNALR-GROUP" : "SIGNALR";
    var extra = new List<string>();
    if (!string.IsNullOrWhiteSpace(evt.WorkerId)) extra.Add($"Worker: {evt.WorkerId}");
    if (!string.IsNullOrWhiteSpace(evt.CorrelationId)) extra.Add($"Trace: {evt.CorrelationId}");
    if (evt.ProcessingDurationMs.HasValue) extra.Add($"{evt.ProcessingDurationMs}ms");
    var extraText = extra.Count > 0 ? $" [{string.Join(", ", extra)}]" : string.Empty;

    WriteColored(
        $"\n[{tag} {localTime:HH:mm:ss}] Đơn {evt.OrderId} ({evt.CustomerName}) | {evt.PreviousStatus} -> {evt.NewStatus}{extraText} | Tổng: {FormatVnd(evt.TotalAmount)} | {evt.Note}",
        color);
}

async Task<bool> TryStartSignalRAsync(HubConnection conn, CancellationToken cancellationToken)
{
    try
    {
        await conn.StartAsync(cancellationToken);
        WriteColored("Đã kết nối tới SignalR Notification Hub.", ConsoleColor.Green);
        return true;
    }
    catch (OperationCanceledException)
    {
        return false;
    }
    catch (Exception ex)
    {
        WriteColored($"Chưa thể kết nối SignalR Hub ({ex.Message}).", ConsoleColor.DarkYellow);
        return false;
    }
}

async Task ConnectSignalRInBackgroundAsync(HubConnection conn, CancellationToken cancellationToken)
{
    while (!cancellationToken.IsCancellationRequested && conn.State == HubConnectionState.Disconnected)
    {
        try
        {
            await Task.Delay(TimeSpan.FromSeconds(5), cancellationToken);
            await conn.StartAsync(cancellationToken);
            WriteColored("\n[SIGNALR] Đã tự động kết nối thành công tới Notification Hub!", ConsoleColor.Green);
            return;
        }
        catch (OperationCanceledException)
        {
            return;
        }
        catch
        {
            // Keep retrying silently until NotificationService is up
        }
    }
}

async Task CreateOrderAndSubscribeAsync(CreateOrderRequest request)
{
    var response = await http.PostAsJsonAsync("orders", request, shutdownCts.Token);
    if (!response.IsSuccessStatusCode)
    {
        var errBody = await response.Content.ReadAsStringAsync(shutdownCts.Token);
        WriteColored($"Tạo đơn thất bại ({(int)response.StatusCode}): {errBody}", ConsoleColor.Red);
        return;
    }

    var created = await response.Content.ReadFromJsonAsync<OrderResponse>(cancellationToken: shutdownCts.Token);
    if (created is null)
    {
        WriteColored("Tạo đơn thành công nhưng không đọc được dữ liệu phản hồi.", ConsoleColor.Yellow);
        return;
    }

    recentOrders.Insert(0, created);
    WriteColored(
        $"Đã tạo đơn {created.Id} | Khách hàng: {created.CustomerName} | Tổng: {FormatVnd(created.TotalAmount)} | Trạng thái: {created.Status}",
        ConsoleColor.Green);

    if (hubConnection.State == HubConnectionState.Connected)
    {
        try
        {
            await hubConnection.InvokeAsync("SubscribeToOrder", created.Id.ToString(), shutdownCts.Token);
            Volatile.Write(ref subState.OrderId, created.Id.ToString());
            WriteColored("Đang lắng nghe cập nhật trạng thái từ Worker qua SignalR...", ConsoleColor.DarkCyan);
        }
        catch
        {
            // Broadcast listener still receives events
        }
    }
}

async Task CreateCustomOrderInteractiveAsync()
{
    var customer = ReadInput("Tên khách hàng: ");
    if (string.IsNullOrWhiteSpace(customer))
    {
        WriteColored("Tên khách hàng không được để trống.", ConsoleColor.Yellow);
        return;
    }

    var email = ReadInput("Email khách hàng (Enter để bỏ qua): ");
    if (string.IsNullOrWhiteSpace(email))
    {
        email = null;
    }

    var items = new List<CreateOrderItemRequest>();
    while (true)
    {
        WriteColored($"\n--- Nhập sản phẩm #{items.Count + 1} ---", ConsoleColor.DarkCyan);
        var product = ReadInput("Tên sản phẩm: ");
        if (string.IsNullOrWhiteSpace(product))
        {
            WriteColored("Tên sản phẩm không được để trống.", ConsoleColor.Yellow);
            continue;
        }

        var qtyInput = ReadInput("Số lượng (mặc định 1, >100 sẽ kích hoạt Failed): ");
        var qty = int.TryParse(qtyInput, out var parsedQty) && parsedQty >= 1 ? parsedQty : 1;

        var priceInput = ReadInput("Đơn giá VNĐ (mặc định 100000): ");
        var price = decimal.TryParse(priceInput, NumberStyles.Number, CultureInfo.InvariantCulture, out var parsedPrice) && parsedPrice > 0
            ? parsedPrice
            : 100_000m;

        items.Add(new CreateOrderItemRequest(product, qty, price));

        var more = ReadInput("Thêm sản phẩm khác? (y/N): ");
        if (!string.Equals(more, "y", StringComparison.OrdinalIgnoreCase))
        {
            break;
        }
    }

    await CreateOrderAndSubscribeAsync(new CreateOrderRequest(customer, email, items));
}

async Task ListOrdersInteractiveAsync()
{
    var statusFilter = ReadInput("Lọc trạng thái (Enter = Tất cả, hoặc Pending / Processing / Completed / Failed / Cancelled): ");
    var customerFilter = ReadInput("Lọc tên khách hàng (Enter = Tất cả): ");
    var queryParams = new List<string>();
    if (!string.IsNullOrWhiteSpace(statusFilter))
    {
        queryParams.Add($"status={Uri.EscapeDataString(statusFilter)}");
    }
    if (!string.IsNullOrWhiteSpace(customerFilter))
    {
        queryParams.Add($"customer={Uri.EscapeDataString(customerFilter)}");
    }

    var url = queryParams.Count == 0
        ? "orders"
        : $"orders?{string.Join("&", queryParams)}";

    var resp = await http.GetAsync(url, shutdownCts.Token);
    if (!resp.IsSuccessStatusCode)
    {
        WriteColored($"Lỗi {(int)resp.StatusCode}: {await resp.Content.ReadAsStringAsync(shutdownCts.Token)}", ConsoleColor.Red);
        return;
    }

    var orders = await resp.Content.ReadFromJsonAsync<List<OrderResponse>>(cancellationToken: shutdownCts.Token) ?? [];
    recentOrders = orders;

    WriteColored($"\nDanh sách đơn hàng ({orders.Count} đơn):", ConsoleColor.Cyan);
    if (orders.Count == 0)
    {
        WriteLineSafe("  (Không có đơn hàng nào)");
        return;
    }

    for (var i = 0; i < orders.Count; i++)
    {
        var o = orders[i];
        var itemSummary = string.Join(", ", o.Items.Select(x => $"{x.ProductName} x{x.Quantity}"));
        WriteColored(
            $"  [{i + 1}] {o.Id} | {o.Status,-10} | {o.CustomerName} | {FormatVnd(o.TotalAmount)} | {o.CreatedAt.ToLocalTime():yyyy-MM-dd HH:mm:ss}",
            GetStatusColor(o.Status));
        WriteLineSafe($"      Sản phẩm: {itemSummary}");
        if (!string.IsNullOrWhiteSpace(o.StatusNote))
        {
            WriteLineSafe($"      Ghi chú:  {o.StatusNote}");
        }
    }
}

async Task ViewOrderDetailInteractiveAsync()
{
    var input = ReadInput("Nhập Mã đơn (GUID đầy đủ, tiền tố mã đơn, hoặc số thứ tự [1..N] từ danh sách gần nhất): ");
    if (string.IsNullOrWhiteSpace(input))
    {
        return;
    }

    var resolvedId = ResolveOrderId(input, recentOrders);
    var resp = await http.GetAsync($"orders/{Uri.EscapeDataString(resolvedId)}", shutdownCts.Token);
    if (!resp.IsSuccessStatusCode)
    {
        WriteColored($"Lỗi {(int)resp.StatusCode}: {await resp.Content.ReadAsStringAsync(shutdownCts.Token)}", ConsoleColor.Red);
        return;
    }

    var detail = await resp.Content.ReadFromJsonAsync<OrderResponse>(cancellationToken: shutdownCts.Token);
    if (detail is null)
    {
        return;
    }

    WriteColored("\n==================== CHI TIẾT ĐƠN HÀNG ====================", ConsoleColor.Cyan);
    WriteLineSafe($"Mã đơn:      {detail.Id}");
    WriteLineSafe($"Khách hàng:  {detail.CustomerName} ({detail.CustomerEmail ?? "Không có email"})");
    WriteColored($"Trạng thái:  {detail.Status}", GetStatusColor(detail.Status));
    if (!string.IsNullOrWhiteSpace(detail.FailureReason))
    {
        WriteColored($"Lý do lỗi:   {detail.FailureReason}", ConsoleColor.Red);
    }
    else
    {
        WriteLineSafe($"Ghi chú:     {detail.StatusNote ?? "—"}");
    }
    WriteLineSafe($"Tạo lúc:     {detail.CreatedAt.ToLocalTime():yyyy-MM-dd HH:mm:ss}");
    WriteLineSafe($"Cập nhật:    {detail.UpdatedAt.ToLocalTime():yyyy-MM-dd HH:mm:ss}");
    WriteLineSafe("Danh sách sản phẩm:");
    foreach (var item in detail.Items)
    {
        WriteLineSafe($"  - {item.ProductName} | SL: {item.Quantity} | Đơn giá: {FormatVnd(item.UnitPrice)} | Thành tiền: {FormatVnd(item.Subtotal)}");
    }
    WriteColored($"TỔNG CỘNG:   {FormatVnd(detail.TotalAmount)}", ConsoleColor.Green);
    WriteColored("===========================================================", ConsoleColor.Cyan);
}

async Task WatchLiveNotificationsAsync()
{
    if (hubConnection.State == HubConnectionState.Disconnected)
    {
        WriteColored("SignalR đang ngắt kết nối. Đang thử kết nối...", ConsoleColor.Yellow);
        await TryStartSignalRAsync(hubConnection, shutdownCts.Token);
    }

    var target = ReadInput("Nhập mã đơn muốn theo dõi riêng (hoặc Enter để theo dõi TẤT CẢ sự kiện): ");
    string? tempSubId = null;

    if (!string.IsNullOrWhiteSpace(target) && hubConnection.State == HubConnectionState.Connected)
    {
        tempSubId = ResolveOrderId(target, recentOrders);
        await hubConnection.InvokeAsync("SubscribeToOrder", tempSubId, shutdownCts.Token);
        Volatile.Write(ref subState.OrderId, tempSubId);
        WriteColored($"Đang theo dõi riêng đơn {tempSubId} (cùng tất cả sự kiện hệ thống).", ConsoleColor.Cyan);
    }
    else
    {
        WriteColored("Đang theo dõi tất cả thông báo trạng thái đơn hàng thời gian thực.", ConsoleColor.Cyan);
    }

    WriteColored("Nhấn Enter để quay lại Menu chính...", ConsoleColor.DarkGray);
    Console.ReadLine();

    if (!string.IsNullOrWhiteSpace(tempSubId) && hubConnection.State == HubConnectionState.Connected)
    {
        try
        {
            await hubConnection.InvokeAsync("UnsubscribeFromOrder", tempSubId, shutdownCts.Token);
            if (Volatile.Read(ref subState.OrderId) == tempSubId)
            {
                Volatile.Write(ref subState.OrderId, null);
            }
        }
        catch
        {
            // Ignore cleanup errors
        }
    }
}

async Task CheckSystemHealthAsync()
{
    WriteColored("\n--- KIỂM TRA TRẠNG THÁI HỆ THỐNG ---", ConsoleColor.Cyan);
    WriteColored($"SignalR Client: {FormatHubState(hubConnection.State)} ({notificationHubUrl})",
        hubConnection.State == HubConnectionState.Connected ? ConsoleColor.Green : ConsoleColor.Yellow);

    if (hubConnection.State == HubConnectionState.Disconnected)
    {
        await TryStartSignalRAsync(hubConnection, shutdownCts.Token);
    }

    try
    {
        var apiResp = await http.GetAsync("health", shutdownCts.Token);
        var body = await apiResp.Content.ReadAsStringAsync(shutdownCts.Token);
        WriteColored($"Order API ({orderApiBaseUrl}/health): {(int)apiResp.StatusCode} {body}",
            apiResp.IsSuccessStatusCode ? ConsoleColor.Green : ConsoleColor.Red);
    }
    catch (Exception ex)
    {
        WriteColored($"Order API ({orderApiBaseUrl}/health): Lỗi kết nối ({ex.Message})", ConsoleColor.Red);
    }

    try
    {
        var hubUri = new Uri(notificationHubUrl);
        var notifHealthUrl = $"{hubUri.Scheme}://{hubUri.Authority}/health";
        using var notifHttp = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
        var notifResp = await notifHttp.GetAsync(notifHealthUrl, shutdownCts.Token);
        var body = await notifResp.Content.ReadAsStringAsync(shutdownCts.Token);
        WriteColored($"Notification Service ({notifHealthUrl}): {(int)notifResp.StatusCode} {body}",
            notifResp.IsSuccessStatusCode ? ConsoleColor.Green : ConsoleColor.Red);
    }
    catch (Exception ex)
    {
        WriteColored($"Notification Service (/health): Lỗi kết nối ({ex.Message})", ConsoleColor.Red);
    }
}

static string ResolveOrderId(string input, List<OrderResponse> recent)
{
    if (int.TryParse(input, out var index) && index >= 1 && index <= recent.Count)
    {
        return recent[index - 1].Id.ToString();
    }

    var prefixMatch = recent.FirstOrDefault(o =>
        o.Id.ToString().StartsWith(input, StringComparison.OrdinalIgnoreCase));
    return prefixMatch is not null ? prefixMatch.Id.ToString() : input;
}

async Task CancelOrRetryOrderInteractiveAsync()
{
    var idInput = ReadInput("Nhập mã đơn (hoặc số thứ tự trong danh sách gần đây): ");
    if (string.IsNullOrWhiteSpace(idInput)) return;

    var orderId = ResolveOrderId(idInput, recentOrders);
    var action = ReadInput("Chọn thao tác (1 = Hủy đơn Pending, 2 = Chạy lại đơn Failed/Cancelled): ");
    var escapedOrderId = Uri.EscapeDataString(orderId);
    var endpoint = action == "2" ? $"orders/{escapedOrderId}/retry" : $"orders/{escapedOrderId}/cancel";

    var resp = await http.PostAsync(endpoint, null, shutdownCts.Token);
    var body = await resp.Content.ReadAsStringAsync(shutdownCts.Token);
    WriteColored($"Kết quả ({(int)resp.StatusCode}): {body}", resp.IsSuccessStatusCode ? ConsoleColor.Green : ConsoleColor.Yellow);
}

async Task ShowMetricsAsync()
{
    var resp = await http.GetAsync("orders/metrics", shutdownCts.Token);
    if (!resp.IsSuccessStatusCode)
    {
        var errBody = await resp.Content.ReadAsStringAsync(shutdownCts.Token);
        WriteColored($"Lỗi {(int)resp.StatusCode}: {(string.IsNullOrWhiteSpace(errBody) ? resp.ReasonPhrase : errBody)}", ConsoleColor.Red);
        return;
    }

    var metrics = await resp.Content.ReadFromJsonAsync<OrderMetricsResponse>(cancellationToken: shutdownCts.Token);
    if (metrics is null)
    {
        WriteColored("Không đọc được dữ liệu metrics.", ConsoleColor.Yellow);
        return;
    }

    WriteColored("=== THỐNG KÊ HỆ THỐNG ===", ConsoleColor.Cyan);
    WriteLineSafe($"  Tổng đơn: {metrics.TotalOrders} | Pending: {metrics.PendingCount} | Processing: {metrics.ProcessingCount} | Completed: {metrics.CompletedCount} | Failed: {metrics.FailedCount} | Cancelled: {metrics.CancelledCount}");
    WriteLineSafe($"  Doanh thu hoàn thành: {FormatVnd(metrics.TotalCompletedRevenue)} | Tỉ lệ thành công: {metrics.SuccessRatePercent}% | TB xử lý: {metrics.AverageProcessingMs} ms | Outbox chờ: {metrics.PendingOutboxCount}");
    if (metrics.OrdersByWorker.Count > 0)
    {
        WriteLineSafe("  Phân bổ theo Worker: " + string.Join(", ", metrics.OrdersByWorker.Select(kv => $"{kv.Key}={kv.Value}")));
    }
}

async Task DeleteOrderInteractiveAsync()
{
    var idInput = ReadInput("Nhập mã đơn cần xóa (hoặc số thứ tự trong danh sách gần đây): ");
    if (string.IsNullOrWhiteSpace(idInput)) return;

    var orderId = ResolveOrderId(idInput, recentOrders);
    var resp = await http.DeleteAsync($"orders/{Uri.EscapeDataString(orderId)}", shutdownCts.Token);
    var body = await resp.Content.ReadAsStringAsync(shutdownCts.Token);
    WriteColored($"Kết quả ({(int)resp.StatusCode}): {body}", resp.IsSuccessStatusCode ? ConsoleColor.Green : ConsoleColor.Yellow);
}

async Task LoginInteractiveAsync(bool allowSkip)
{
    WriteColored("\n--- ĐĂNG NHẬP TÀI KHOẢN (JWT) ---", ConsoleColor.Cyan);
    WriteLineSafe("  [1] Admin mặc định (admin / Admin@123)");
    WriteLineSafe("  [2] Customer mặc định (customer / Customer@123)");
    WriteLineSafe("  [3] Nhập tài khoản thủ công");
    WriteLineSafe("  [4] Đăng ký tài khoản mới");
    WriteLineSafe(allowSkip ? "  [0] Bỏ qua (đăng nhập sau)" : "  [0] Hủy / Quay lại menu");

    var choice = ReadInput("Chọn (mặc định 1): ");
    if (string.IsNullOrWhiteSpace(choice)) choice = "1";
    if (choice == "0") return;

    if (choice is not ("1" or "2" or "3" or "4"))
    {
        WriteColored("Lựa chọn không hợp lệ. Vui lòng chọn từ 0 đến 4.", ConsoleColor.Yellow);
        return;
    }

    try
    {
        HttpResponseMessage resp;
        if (choice == "4")
        {
            var username = ReadInput("Username: ") ?? "";
            var email = ReadInput("Email: ") ?? "";
            var fullName = ReadInput("Họ tên: ") ?? "";
            var password = ReadInput("Mật khẩu (>=6 ký tự): ") ?? "";
            resp = await http.PostAsJsonAsync("auth/register", new RegisterRequest(username, email, fullName, password), shutdownCts.Token);
        }
        else
        {
            var (user, pass) = choice switch
            {
                "1" => ("admin", "Admin@123"),
                "2" => ("customer", "Customer@123"),
                "3" => (ReadInput("Username hoặc Email: ") ?? "", ReadInput("Mật khẩu: ") ?? ""),
                _ => throw new InvalidOperationException($"Unexpected choice: {choice}")
            };
            resp = await http.PostAsJsonAsync("auth/login", new LoginRequest(user, pass), shutdownCts.Token);
        }

        if (!resp.IsSuccessStatusCode)
        {
            WriteColored($"Xác thực thất bại ({(int)resp.StatusCode}): {await resp.Content.ReadAsStringAsync(shutdownCts.Token)}", ConsoleColor.Red);
            return;
        }

        var auth = await resp.Content.ReadFromJsonAsync<AuthResponse>(cancellationToken: shutdownCts.Token);
        if (auth is not null)
        {
            currentSession = auth;
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", auth.Token);
            WriteColored($"Đăng nhập thành công: {auth.User.FullName} (@{auth.User.Username}, Role: {auth.User.Role})", ConsoleColor.Green);
        }
    }
    catch (Exception ex)
    {
        WriteColored($"Chưa thể xác thực với Order API ({ex.Message}). Bạn có thể chọn mục 11 để đăng nhập lại.", ConsoleColor.Yellow);
    }
}

static ConsoleColor GetStatusColor(string? status) => status switch
{
    "Pending" => ConsoleColor.Yellow,
    "Processing" => ConsoleColor.Cyan,
    "Completed" => ConsoleColor.Green,
    "Failed" => ConsoleColor.Red,
    "Cancelled" => ConsoleColor.DarkGray,
    _ => ConsoleColor.White
};

static string FormatHubState(HubConnectionState state) => state switch
{
    HubConnectionState.Connected => "Đã kết nối",
    HubConnectionState.Connecting => "Đang kết nối...",
    HubConnectionState.Reconnecting => "Đang kết nối lại...",
    _ => "Ngắt kết nối"
};

static string FormatVnd(decimal amount) =>
    $"{amount.ToString("N0", CultureInfo.GetCultureInfo("vi-VN"))} đ";

static (string ApiUrl, string HubUrl, bool ShowHelp) ParseArguments(string[] cliArgs)
{
    var apiUrl = Environment.GetEnvironmentVariable("ORDER_API_URL") ?? "http://localhost:5001";
    var hubUrl = Environment.GetEnvironmentVariable("NOTIFICATION_HUB_URL") ?? "http://localhost:5002/hubs/orders";
    var positional = new List<string>();

    for (var i = 0; i < cliArgs.Length; i++)
    {
        var arg = cliArgs[i];
        switch (arg.ToLowerInvariant())
        {
            case "-h":
            case "--help":
                return (apiUrl, hubUrl, true);

            case "--api":
            case "--api-url":
                if (i + 1 < cliArgs.Length) apiUrl = cliArgs[++i];
                break;

            case "--hub":
            case "--hub-url":
                if (i + 1 < cliArgs.Length) hubUrl = cliArgs[++i];
                break;

            default:
                if (arg.StartsWith("--api=", StringComparison.OrdinalIgnoreCase))
                {
                    apiUrl = arg["--api=".Length..];
                }
                else if (arg.StartsWith("--api-url=", StringComparison.OrdinalIgnoreCase))
                {
                    apiUrl = arg["--api-url=".Length..];
                }
                else if (arg.StartsWith("--hub=", StringComparison.OrdinalIgnoreCase))
                {
                    hubUrl = arg["--hub=".Length..];
                }
                else if (arg.StartsWith("--hub-url=", StringComparison.OrdinalIgnoreCase))
                {
                    hubUrl = arg["--hub-url=".Length..];
                }
                else if (arg.StartsWith("http://", StringComparison.OrdinalIgnoreCase) ||
                         arg.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
                {
                    positional.Add(arg);
                }
                break;
        }
    }

    if (positional.Count >= 1) apiUrl = positional[0];
    if (positional.Count >= 2) hubUrl = positional[1];

    return (apiUrl.TrimEnd('/'), hubUrl.TrimEnd('/'), false);
}

static void PrintUsage()
{
    Console.WriteLine("Cách dùng: dotnet run --project src/OrderClient -- [tùy chọn]");
    Console.WriteLine();
    Console.WriteLine("Tùy chọn:");
    Console.WriteLine("  --api, --api-url <url>   URL gốc của Order API (mặc định: $ORDER_API_URL hoặc http://localhost:5001)");
    Console.WriteLine("  --hub, --hub-url <url>   URL của SignalR Hub (mặc định: $NOTIFICATION_HUB_URL hoặc http://localhost:5002/hubs/orders)");
    Console.WriteLine("  -h, --help               Hiển thị hướng dẫn sử dụng");
    Console.WriteLine();
    Console.WriteLine("Ví dụ:");
    Console.WriteLine("  dotnet run --project src/OrderClient -- --api http://localhost:5001 --hub http://localhost:5002/hubs/orders");
}

sealed class SubscriptionState
{
    public string? OrderId;
}

sealed class ForeverRetryPolicy : IRetryPolicy
{
    private static readonly TimeSpan[] Delays =
    [
        TimeSpan.Zero,
        TimeSpan.FromSeconds(2),
        TimeSpan.FromSeconds(5),
        TimeSpan.FromSeconds(5),
        TimeSpan.FromSeconds(10)
    ];

    public TimeSpan? NextRetryDelay(RetryContext retryContext)
    {
        var index = Math.Min((int)retryContext.PreviousRetryCount, Delays.Length - 1);
        return Delays[index];
    }
}
