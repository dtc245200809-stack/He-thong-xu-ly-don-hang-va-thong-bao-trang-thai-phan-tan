using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;
using Shared.Data;
using Shared.Entities;
using Shared.Logging;
using Shared.Security;
using Xunit;

namespace DistributedOrderSystem.Tests;

public class SharedTests
{
    [Fact]
    public void PasswordHasher_HashAndVerify_RoundTripWrongPasswordAndUniqueSalts()
    {
        const string password = "StrongPassword@2026!";

        var hash1 = PasswordHasher.Hash(password);
        var hash2 = PasswordHasher.Hash(password);

        Assert.NotEqual(hash1, hash2);
        Assert.NotEqual(hash1.Split('.')[1], hash2.Split('.')[1]);

        Assert.True(PasswordHasher.Verify(password, hash1));
        Assert.True(PasswordHasher.Verify(password, hash2));
        Assert.False(PasswordHasher.Verify("WrongPassword@2026!", hash1));
        Assert.False(PasswordHasher.Verify(string.Empty, hash1));
    }

    [Theory]
    [MemberData(nameof(MalformedHashes))]
    public void PasswordHasher_Verify_MalformedHashes_ReturnsFalseWithoutThrowing(string malformedHash)
    {
        var ex = Record.Exception(() =>
        {
            var result = PasswordHasher.Verify("AnyPassword123!", malformedHash);
            Assert.False(result);
        });

        Assert.Null(ex);
    }

    public static TheoryData<string> MalformedHashes =>
    [
        "",
        "   ",
        "bad",
        "100000.AAAA.",
        "100000..AAAA",
        "0.AAAA.AAAA",
        "-100.AAAA.AAAA",
        "notanumber.AAAA.AAAA",
        "100000.not_base64!.not_base64!",
        "100000.AAAA.BBBB",
        $"100000.{Convert.ToBase64String(new byte[16])}.{Convert.ToBase64String(new byte[16])}"
    ];

    [Theory]
    [InlineData(LogLevel.None, false)]
    [InlineData(LogLevel.Trace, false)]
    [InlineData(LogLevel.Debug, false)]
    [InlineData(LogLevel.Information, true)]
    [InlineData(LogLevel.Warning, true)]
    [InlineData(LogLevel.Error, true)]
    [InlineData(LogLevel.Critical, true)]
    public void DailyFileLoggerProvider_IsEnabled_FiltersNoneAndBelowInformation(LogLevel level, bool expectedEnabled)
    {
        var tempDir = CreateTempLogDirectory();
        try
        {
            using var provider = new DailyFileLoggerProvider("TestService", tempDir);
            var logger = provider.CreateLogger("TestCategory");

            Assert.Equal(expectedEnabled, logger.IsEnabled(level));
        }
        finally
        {
            CleanupTempDirectory(tempDir);
        }
    }

    [Fact]
    public async Task DailyFileLoggerProvider_ConcurrentWritesFromMultipleProviders_SucceedCleanly()
    {
        var tempDir = CreateTempLogDirectory();
        try
        {
            const int providerCount = 4;
            const int entriesPerProvider = 25;

            var providers = Enumerable.Range(0, providerCount)
                .Select(_ => new DailyFileLoggerProvider("ConcurrentSvc", tempDir))
                .ToList();

            try
            {
                var tasks = providers.Select((provider, providerIdx) => Task.Run(() =>
                {
                    var logger = provider.CreateLogger($"Worker.{providerIdx}");
                    for (var i = 0; i < entriesPerProvider; i++)
                    {
                        logger.LogInformation("Concurrent log entry {ProviderIdx}-{EntryIdx}", providerIdx, i);
                    }
                })).ToArray();

                var ex = await Record.ExceptionAsync(() => Task.WhenAll(tasks));
                Assert.Null(ex);
            }
            finally
            {
                foreach (var provider in providers)
                {
                    provider.Dispose();
                }
            }

            var logFiles = Directory.GetFiles(tempDir, "ConcurrentSvc-*.log");
            var logFile = Assert.Single(logFiles);
            var content = await File.ReadAllTextAsync(logFile);
            Assert.Contains("Concurrent log entry 0-0", content);
            Assert.Contains($"Concurrent log entry {providerCount - 1}-{entriesPerProvider - 1}", content);
        }
        finally
        {
            CleanupTempDirectory(tempDir);
        }
    }

    [Fact]
    public void DailyFileLoggerProvider_FormatsExceptionDetails_AndDisposeDoesNotThrowOnSubsequentLogs()
    {
        var tempDir = CreateTempLogDirectory();
        try
        {
            var provider = new DailyFileLoggerProvider("ExceptionSvc", tempDir);
            var logger = provider.CreateLogger("Orders.Processor");

            var simulatedEx = new InvalidOperationException("Boom during order processing");
            logger.LogError(simulatedEx, "Failed processing order {OrderId}", "ORD-999");

            var logFile = Assert.Single(Directory.GetFiles(tempDir, "ExceptionSvc-*.log"));
            var content = File.ReadAllText(logFile);
            Assert.Contains("[ERR] [Orders.Processor] Failed processing order ORD-999", content);
            Assert.Contains(nameof(InvalidOperationException), content);
            Assert.Contains("Boom during order processing", content);

            // Clean disposal (including idempotent double dispose and subsequent Log calls)
            var disposeEx = Record.Exception(() =>
            {
                provider.Dispose();
                provider.Dispose();
                logger.LogInformation("Log after dispose should be safely ignored");
            });

            Assert.Null(disposeEx);
        }
        finally
        {
            CleanupTempDirectory(tempDir);
        }
    }

    [Fact]
    public async Task OrderDbContext_SeedUsersIfEmptyAsync_IsIdempotentAcrossRepeatedCalls()
    {
        var options = new DbContextOptionsBuilder<OrderDbContext>()
            .UseInMemoryDatabase($"SharedTests_SeedUsers_{Guid.NewGuid():N}")
            .Options;

        await using var db = new OrderDbContext(options);

        await OrderDbContext.SeedUsersIfEmptyAsync(db);
        await OrderDbContext.SeedUsersIfEmptyAsync(db);
        await OrderDbContext.SeedUsersIfEmptyAsync(db);

        var users = await db.Users.OrderBy(u => u.Username).ToListAsync();
        Assert.Equal(2, users.Count);

        var admin = Assert.Single(users, u => u.Username == "admin");
        var customer = Assert.Single(users, u => u.Username == "customer");

        Assert.Equal(UserRoles.Admin, admin.Role);
        Assert.Equal(UserRoles.Customer, customer.Role);
        Assert.True(PasswordHasher.Verify("Admin@123", admin.PasswordHash));
        Assert.True(PasswordHasher.Verify("Customer@123", customer.PasswordHash));
    }

    private static string CreateTempLogDirectory()
    {
        var dir = Path.Combine(Path.GetTempPath(), $"DistributedOrderSystem_LogTests_{Guid.NewGuid():N}");
        Directory.CreateDirectory(dir);
        return dir;
    }

    private static void CleanupTempDirectory(string dir)
    {
        try
        {
            if (Directory.Exists(dir))
            {
                Directory.Delete(dir, recursive: true);
            }
        }
        catch
        {
            // Ignore cleanup race on Windows temp directory.
        }
    }
}
