using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;
using Shared.Entities;

namespace OrderApi.Security;

public interface IJwtTokenService
{
    (string Token, DateTime ExpiresAt) GenerateToken(User user);
    ClaimsPrincipal? ValidateToken(string token);
}

/// <summary>
/// Issues and validates standard RFC 7519 HS256 JWT tokens.
/// </summary>
public sealed class JwtTokenService : IJwtTokenService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private static readonly string EncodedHeader = Base64UrlEncode(Encoding.UTF8.GetBytes("""{"alg":"HS256","typ":"JWT"}"""));

    private readonly JwtOptions _options;
    private readonly byte[] _signingKey;

    public JwtTokenService(IOptions<JwtOptions> options)
    {
        _options = options.Value;
        _signingKey = Encoding.UTF8.GetBytes(_options.SecretKey);
        if (_signingKey.Length < 32)
        {
            throw new InvalidOperationException("Jwt:SecretKey must be at least 32 bytes long.");
        }
    }

    public (string Token, DateTime ExpiresAt) GenerateToken(User user)
    {
        var now = DateTimeOffset.UtcNow;
        var expiresAt = now.AddMinutes(Math.Max(5, _options.ExpirationMinutes));

        var payload = new Dictionary<string, object>
        {
            ["sub"] = user.Id.ToString(),
            ["unique_name"] = user.Username,
            ["email"] = user.Email,
            ["name"] = user.FullName,
            ["role"] = user.Role,
            ["iss"] = _options.Issuer,
            ["aud"] = _options.Audience,
            ["iat"] = now.ToUnixTimeSeconds(),
            ["nbf"] = now.ToUnixTimeSeconds(),
            ["exp"] = expiresAt.ToUnixTimeSeconds(),
            ["jti"] = Guid.NewGuid().ToString("N")
        };

        var payloadBytes = JsonSerializer.SerializeToUtf8Bytes(payload, JsonOptions);
        var encodedPayload = Base64UrlEncode(payloadBytes);
        var signingInput = $"{EncodedHeader}.{encodedPayload}";
        var signature = ComputeSignature(signingInput);

        return ($"{signingInput}.{signature}", expiresAt.UtcDateTime);
    }

    public ClaimsPrincipal? ValidateToken(string token)
    {
        if (string.IsNullOrWhiteSpace(token))
        {
            return null;
        }

        var segments = token.Split('.');
        if (segments.Length != 3)
        {
            return null;
        }

        try
        {
            var headerJson = Base64UrlDecode(segments[0]);
            using var headerDoc = JsonDocument.Parse(headerJson);
            if (!headerDoc.RootElement.TryGetProperty("alg", out var algProp) ||
                !string.Equals(algProp.GetString(), "HS256", StringComparison.Ordinal))
            {
                return null;
            }

            var signingInput = $"{segments[0]}.{segments[1]}";
            var expectedSig = ComputeSignatureBytes(signingInput);
            var actualSig = Base64UrlDecode(segments[2]);

            if (actualSig.Length != expectedSig.Length ||
                !CryptographicOperations.FixedTimeEquals(actualSig, expectedSig))
            {
                return null;
            }

            var payloadBytes = Base64UrlDecode(segments[1]);
            using var payloadDoc = JsonDocument.Parse(payloadBytes);
            var root = payloadDoc.RootElement;

            var nowUnix = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
            if (!root.TryGetProperty("exp", out var expProp) ||
                expProp.ValueKind != JsonValueKind.Number ||
                !expProp.TryGetInt64(out var expUnix) ||
                expUnix <= nowUnix)
            {
                return null;
            }

            if (root.TryGetProperty("nbf", out var nbfProp) &&
                (nbfProp.ValueKind != JsonValueKind.Number ||
                 !nbfProp.TryGetInt64(out var nbfUnix) ||
                 nbfUnix > nowUnix + 30))
            {
                return null;
            }

            if (!root.TryGetProperty("iss", out var issProp) ||
                !string.Equals(issProp.GetString(), _options.Issuer, StringComparison.Ordinal))
            {
                return null;
            }

            if (!root.TryGetProperty("aud", out var audProp) ||
                !string.Equals(audProp.GetString(), _options.Audience, StringComparison.Ordinal))
            {
                return null;
            }

            var sub = root.TryGetProperty("sub", out var subProp) ? subProp.GetString() : null;
            var username = root.TryGetProperty("unique_name", out var nameProp) ? nameProp.GetString() : null;
            var email = root.TryGetProperty("email", out var emailProp) ? emailProp.GetString() : null;
            var fullName = root.TryGetProperty("name", out var fullNameProp) ? fullNameProp.GetString() : null;
            var role = root.TryGetProperty("role", out var roleProp) ? roleProp.GetString() : null;

            if (string.IsNullOrWhiteSpace(sub) || string.IsNullOrWhiteSpace(username))
            {
                return null;
            }

            var claims = new List<Claim>
            {
                new(ClaimTypes.NameIdentifier, sub),
                new(ClaimTypes.Name, username),
                new(ClaimTypes.Role, string.IsNullOrWhiteSpace(role) ? UserRoles.Customer : role)
            };

            if (!string.IsNullOrWhiteSpace(email))
            {
                claims.Add(new Claim(ClaimTypes.Email, email));
            }

            if (!string.IsNullOrWhiteSpace(fullName))
            {
                claims.Add(new Claim("full_name", fullName));
            }

            var identity = new ClaimsIdentity(claims, JwtAuthenticationHandler.SchemeName);
            return new ClaimsPrincipal(identity);
        }
        catch
        {
            return null;
        }
    }

    private string ComputeSignature(string signingInput)
        => Base64UrlEncode(ComputeSignatureBytes(signingInput));

    private byte[] ComputeSignatureBytes(string signingInput)
    {
        using var hmac = new HMACSHA256(_signingKey);
        return hmac.ComputeHash(Encoding.UTF8.GetBytes(signingInput));
    }

    private static string Base64UrlEncode(byte[] input)
        => Convert.ToBase64String(input)
            .TrimEnd('=')
            .Replace('+', '-')
            .Replace('/', '_');

    private static byte[] Base64UrlDecode(string input)
    {
        var padded = input.Replace('-', '+').Replace('_', '/');
        switch (padded.Length % 4)
        {
            case 2: padded += "=="; break;
            case 3: padded += "="; break;
        }
        return Convert.FromBase64String(padded);
    }
}
