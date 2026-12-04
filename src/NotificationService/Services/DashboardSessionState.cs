using Shared.Contracts;
using Shared.Entities;

namespace NotificationService.Services;

/// <summary>
/// Holds per-circuit Blazor dashboard configuration and JWT authentication session state.
/// </summary>
public sealed class DashboardSessionState
{
    private readonly string _defaultApiBaseUrl;

    public DashboardSessionState(IConfiguration configuration)
    {
        var configured = configuration["OrderApi:PublicUrl"];
        _defaultApiBaseUrl = NormalizeUrl(string.IsNullOrWhiteSpace(configured) ? "http://localhost:5001" : configured);
        ApiBaseUrl = _defaultApiBaseUrl;
    }

    public string DefaultApiBaseUrl => _defaultApiBaseUrl;

    public string ApiBaseUrl { get; set; }

    public string HubPath { get; set; } = "/hubs/orders";

    public string? Token { get; private set; }

    public DateTime? ExpiresAt { get; private set; }

    public UserProfileResponse? CurrentUser { get; private set; }

    public bool IsAuthenticated => !string.IsNullOrWhiteSpace(Token) && CurrentUser is not null;

    public bool IsAdmin => IsAuthenticated &&
        string.Equals(CurrentUser!.Role, UserRoles.Admin, StringComparison.OrdinalIgnoreCase);

    public event Action? OnChange;

    public void SetSession(AuthResponse auth)
    {
        ArgumentNullException.ThrowIfNull(auth);
        Token = auth.Token;
        ExpiresAt = auth.ExpiresAt;
        CurrentUser = auth.User;
        NotifyChanged();
    }

    public void UpdateCurrentUser(UserProfileResponse user)
    {
        ArgumentNullException.ThrowIfNull(user);
        CurrentUser = user;
        NotifyChanged();
    }

    public void ClearSession()
    {
        Token = null;
        ExpiresAt = null;
        CurrentUser = null;
        NotifyChanged();
    }

    public void SetApiBaseUrl(string? apiBaseUrl, string? hubPath = null)
    {
        ApiBaseUrl = NormalizeUrl(string.IsNullOrWhiteSpace(apiBaseUrl) ? _defaultApiBaseUrl : apiBaseUrl);
        if (!string.IsNullOrWhiteSpace(hubPath))
        {
            HubPath = hubPath.Trim();
        }
        NotifyChanged();
    }

    public void ResetConfig()
    {
        ApiBaseUrl = _defaultApiBaseUrl;
        HubPath = "/hubs/orders";
        NotifyChanged();
    }

    public void NotifyChanged() => OnChange?.Invoke();

    private static string NormalizeUrl(string url) => url.Trim().TrimEnd('/');
}
