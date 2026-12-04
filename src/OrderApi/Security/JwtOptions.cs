namespace OrderApi.Security;

public sealed class JwtOptions
{
    public const string SectionName = "Jwt";

    public string Issuer { get; set; } = "DistributedOrderSystem.OrderApi";
    public string Audience { get; set; } = "DistributedOrderSystem.Clients";
    public string SecretKey { get; set; } = "DistributedOrderSystem-Dev-Jwt-Secret-Key-2026-Minimum32Bytes!";
    public int ExpirationMinutes { get; set; } = 480;
}
