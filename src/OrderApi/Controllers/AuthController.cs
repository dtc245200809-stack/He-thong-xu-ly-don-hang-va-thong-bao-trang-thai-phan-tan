using System.Security.Claims;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using OrderApi.Security;
using Shared.Contracts;
using Shared.Data;
using Shared.Entities;
using Shared.Security;

namespace OrderApi.Controllers;

[ApiController]
[Route("auth")]
public class AuthController : ControllerBase
{
    private readonly OrderDbContext _db;
    private readonly IJwtTokenService _tokenService;
    private readonly ILogger<AuthController> _logger;

    public AuthController(
        OrderDbContext db,
        IJwtTokenService tokenService,
        ILogger<AuthController> logger)
    {
        _db = db;
        _tokenService = tokenService;
        _logger = logger;
    }

    /// <summary>
    /// Đăng ký tài khoản khách hàng mới và cấp JWT token.
    /// </summary>
    [HttpPost("register")]
    [AllowAnonymous]
    [ProducesResponseType(typeof(AuthResponse), StatusCodes.Status201Created)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status409Conflict)]
    public async Task<ActionResult<AuthResponse>> Register(
        [FromBody] RegisterRequest request,
        CancellationToken cancellationToken = default)
    {
        if (request is null ||
            string.IsNullOrWhiteSpace(request.Username) ||
            string.IsNullOrWhiteSpace(request.Email) ||
            string.IsNullOrWhiteSpace(request.FullName) ||
            string.IsNullOrWhiteSpace(request.Password))
        {
            return BadRequest(new { message = "Username, email, fullName and password are required." });
        }

        var username = request.Username.Trim();
        var email = request.Email.Trim();
        var fullName = request.FullName.Trim();

        if (username.Length < 3 || username.Length > 64)
        {
            return BadRequest(new { message = "Username must be between 3 and 64 characters." });
        }

        if (email.Length == 0 || email.Length > 200)
        {
            return BadRequest(new { message = "Valid email is required." });
        }

        if (fullName.Length == 0)
        {
            return BadRequest(new { message = "FullName is required." });
        }

        if (request.Password.Length < 6)
        {
            return BadRequest(new { message = "Password must be at least 6 characters." });
        }

        var usernameLower = username.ToLowerInvariant();
        var emailLower = email.ToLowerInvariant();

        var exists = await _db.Users.AnyAsync(
            u => u.Username.ToLower() == usernameLower || u.Email.ToLower() == emailLower,
            cancellationToken);

        if (exists)
        {
            return Conflict(new { message = "Username or email is already registered." });
        }

        var user = new User
        {
            Id = Guid.NewGuid(),
            Username = username,
            Email = email,
            FullName = fullName,
            PasswordHash = PasswordHasher.Hash(request.Password),
            Role = UserRoles.Customer,
            CreatedAt = DateTime.UtcNow
        };

        _db.Users.Add(user);
        try
        {
            await _db.SaveChangesAsync(cancellationToken);
        }
        catch (DbUpdateException ex)
        {
            _db.Entry(user).State = EntityState.Detached;

            var duplicateExists = await _db.Users
                .AsNoTracking()
                .AnyAsync(
                    u => u.Username.ToLower() == usernameLower || u.Email.ToLower() == emailLower,
                    CancellationToken.None);

            if (duplicateExists || IsUniqueConstraintViolation(ex))
            {
                return Conflict(new { message = "Username or email is already registered." });
            }

            throw;
        }

        _logger.LogInformation("Registered new user {Username} ({Role})", user.Username, user.Role);

        var (token, expiresAt) = _tokenService.GenerateToken(user);
        return CreatedAtAction(nameof(GetCurrentUser), new AuthResponse(token, expiresAt, user.ToResponse()));
    }

    /// <summary>
    /// Đăng nhập bằng username hoặc email để nhận JWT Bearer token.
    /// </summary>
    [HttpPost("login")]
    [AllowAnonymous]
    [ProducesResponseType(typeof(AuthResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    public async Task<ActionResult<AuthResponse>> Login(
        [FromBody] LoginRequest request,
        CancellationToken cancellationToken = default)
    {
        if (request is null ||
            string.IsNullOrWhiteSpace(request.UsernameOrEmail) ||
            string.IsNullOrWhiteSpace(request.Password))
        {
            return BadRequest(new { message = "UsernameOrEmail and password are required." });
        }

        var lookup = request.UsernameOrEmail.Trim().ToLowerInvariant();
        var user = await _db.Users.FirstOrDefaultAsync(
            u => u.Username.ToLower() == lookup || u.Email.ToLower() == lookup,
            cancellationToken);

        if (user is null || !PasswordHasher.Verify(request.Password, user.PasswordHash))
        {
            _logger.LogWarning("Failed login attempt for '{LoginIdentifier}'", request.UsernameOrEmail.Trim());
            return Unauthorized(new { message = "Invalid username/email or password." });
        }

        _logger.LogInformation("User {Username} ({Role}) logged in successfully.", user.Username, user.Role);

        var (token, expiresAt) = _tokenService.GenerateToken(user);
        return Ok(new AuthResponse(token, expiresAt, user.ToResponse()));
    }

    /// <summary>
    /// Lấy thông tin tài khoản hiện đang đăng nhập.
    /// </summary>
    [HttpGet("me")]
    [Authorize]
    [ProducesResponseType(typeof(UserProfileResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    public async Task<ActionResult<UserProfileResponse>> GetCurrentUser(CancellationToken cancellationToken = default)
    {
        var userIdRaw = User.FindFirstValue(ClaimTypes.NameIdentifier);
        if (!Guid.TryParse(userIdRaw, out var userId))
        {
            return Unauthorized(new { message = "Invalid user identity claim." });
        }

        var user = await _db.Users
            .AsNoTracking()
            .FirstOrDefaultAsync(u => u.Id == userId, cancellationToken);

        if (user is null)
        {
            return Unauthorized(new { message = "User account no longer exists." });
        }

        return Ok(user.ToResponse());
    }

    /// <summary>
    /// Xem danh sách tài khoản trong hệ thống (chỉ Admin).
    /// </summary>
    [HttpGet("users")]
    [Authorize(Roles = UserRoles.Admin)]
    [ProducesResponseType(typeof(List<UserProfileResponse>), StatusCodes.Status200OK)]
    public async Task<ActionResult<List<UserProfileResponse>>> GetUsers(CancellationToken cancellationToken = default)
    {
        var users = await _db.Users
            .AsNoTracking()
            .OrderBy(u => u.CreatedAt)
            .ToListAsync(cancellationToken);

        return Ok(users.Select(u => u.ToResponse()).ToList());
    }

    private static bool IsUniqueConstraintViolation(DbUpdateException ex)
        => ex.InnerException is Npgsql.PostgresException { SqlState: "23505" };
}
