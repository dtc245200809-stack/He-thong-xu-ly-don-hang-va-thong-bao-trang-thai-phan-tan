using System.Globalization;
using System.Text.Json;

namespace NotificationService.Components.Shared;

public sealed class OrderItemDraft
{
    public string ProductName { get; set; } = string.Empty;
    public int Quantity { get; set; } = 1;
    public decimal UnitPrice { get; set; } = 100000m;
}

public static class OrderUiHelpers
{
    private static readonly CultureInfo ViCulture = CultureInfo.GetCultureInfo("vi-VN");

    private static readonly JsonSerializerOptions PrettyJsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = true
    };

    private static readonly IReadOnlyDictionary<string, string> StatusLabels =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["None"] = "Khởi tạo",
            ["Pending"] = "Pending (Chờ xử lý)",
            ["Processing"] = "Processing (Đang xử lý)",
            ["Completed"] = "Completed (Hoàn thành)",
            ["Failed"] = "Failed (Thất bại)",
            ["Cancelled"] = "Cancelled (Đã hủy)"
        };

    public static string FormatCurrency(decimal amount)
        => $"{amount.ToString("#,##0", ViCulture)} đ";

    public static string FormatDateTime(DateTime? dt)
        => dt.HasValue
            ? dt.Value.ToLocalTime().ToString("HH:mm:ss dd/MM/yyyy", ViCulture)
            : "—";

    public static string FormatDateTimeString(string? iso)
    {
        if (string.IsNullOrWhiteSpace(iso)) return "—";
        return DateTime.TryParse(iso, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed)
            ? FormatDateTime(parsed)
            : iso;
    }

    public static string FormatTime(DateTime dt)
        => dt.ToLocalTime().ToString("HH:mm:ss", ViCulture);

    public static string FormatDate(DateTime dt)
        => dt.ToLocalTime().ToString("dd/MM/yyyy", ViCulture);

    public static string GetStatusLabel(string? status)
        => status is not null && StatusLabels.TryGetValue(status, out var label)
            ? label
            : (status ?? string.Empty);

    public static string ShortId(Guid id)
        => id.ToString()[..8];

    public static string ToPrettyJson<T>(T value)
        => JsonSerializer.Serialize(value, PrettyJsonOptions);
}
