using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.Logging;

namespace Shared.Logging;

public static class FileLoggerExtensions
{
    /// <summary>
    /// Adds a thread-safe daily rolling file logger writing to logs/{serviceName}-yyyy-MM-dd.log.
    /// </summary>
    public static ILoggingBuilder AddDailyFileLogger(
        this ILoggingBuilder builder,
        string serviceName,
        string? logDirectory = null)
    {
        var resolvedDir = string.IsNullOrWhiteSpace(logDirectory)
            ? Path.Combine(AppContext.BaseDirectory, "logs")
            : logDirectory;

        builder.AddProvider(new DailyFileLoggerProvider(serviceName, resolvedDir));
        return builder;
    }
}

public sealed class DailyFileLoggerProvider : ILoggerProvider
{
    private static readonly Encoding Utf8NoBom = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false);
    private static readonly object[] PathLocks = CreatePathLocks(256);

    private readonly string _serviceName;
    private readonly string _logDirectory;
    private readonly object _writeLock = new();
    private readonly ConcurrentDictionary<string, DailyFileLogger> _loggers = new(StringComparer.Ordinal);
    private volatile bool _disposed;

    private static object[] CreatePathLocks(int count)
    {
        var locks = new object[count];
        for (var i = 0; i < count; i++)
        {
            locks[i] = new object();
        }
        return locks;
    }

    public DailyFileLoggerProvider(string serviceName, string logDirectory)
    {
        _serviceName = serviceName;
        _logDirectory = logDirectory;
    }

    public ILogger CreateLogger(string categoryName)
        => _loggers.GetOrAdd(categoryName, name => new DailyFileLogger(name, this));

    internal void WriteEntry(LogLevel level, string categoryName, string message, Exception? exception)
    {
        if (_disposed)
        {
            return;
        }

        var now = DateTime.Now;
        var levelTag = level switch
        {
            LogLevel.Trace => "TRC",
            LogLevel.Debug => "DBG",
            LogLevel.Information => "INF",
            LogLevel.Warning => "WRN",
            LogLevel.Error => "ERR",
            LogLevel.Critical => "CRT",
            _ => "LOG"
        };

        var sb = new StringBuilder();
        sb.Append('[')
          .Append(now.ToString("yyyy-MM-dd HH:mm:ss.fff"))
          .Append("] [")
          .Append(levelTag)
          .Append("] [")
          .Append(categoryName)
          .Append("] ")
          .AppendLine(message);

        if (exception is not null)
        {
            sb.AppendLine(exception.ToString());
        }

        var payload = sb.ToString();
        var filePath = Path.Combine(_logDirectory, $"{_serviceName}-{now:yyyy-MM-dd}.log");

        string canonicalPath;
        try
        {
            canonicalPath = Path.GetFullPath(filePath);
        }
        catch
        {
            return;
        }

        var pathLock = PathLocks[(uint)StringComparer.OrdinalIgnoreCase.GetHashCode(canonicalPath) % (uint)PathLocks.Length];

        lock (_writeLock)
        {
            if (_disposed)
            {
                return;
            }

            lock (pathLock)
            {
                try
                {
                    Directory.CreateDirectory(_logDirectory);

                    const int maxAttempts = 30;
                    for (var attempt = 1; attempt <= maxAttempts; attempt++)
                    {
                        try
                        {
                            using var stream = new FileStream(
                                canonicalPath,
                                FileMode.Append,
                                FileAccess.Write,
                                FileShare.Read);
                            using var writer = new StreamWriter(stream, Utf8NoBom);
                            writer.Write(payload);
                            writer.Flush();
                            break;
                        }
                        catch (IOException) when (attempt < maxAttempts)
                        {
                            Thread.Sleep(Math.Min(50, 2 * attempt));
                        }
                    }
                }
                catch
                {
                    // Ignore disk/permission logging failures so service execution is never disrupted.
                }
            }
        }
    }

    public void Dispose()
    {
        lock (_writeLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _loggers.Clear();
        }
    }

    private sealed class DailyFileLogger : ILogger
    {
        private readonly string _categoryName;
        private readonly DailyFileLoggerProvider _provider;

        public DailyFileLogger(string categoryName, DailyFileLoggerProvider provider)
        {
            _categoryName = categoryName;
            _provider = provider;
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel)
            => !_provider._disposed && logLevel != LogLevel.None && logLevel >= LogLevel.Information;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel))
            {
                return;
            }

            var message = formatter(state, exception);
            if (string.IsNullOrEmpty(message) && exception is null)
            {
                return;
            }

            _provider.WriteEntry(logLevel, _categoryName, message, exception);
        }
    }
}
