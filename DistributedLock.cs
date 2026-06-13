using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace GaoXinLibrary.Redis;

/// <summary>
/// 单 Redis 实例分布式锁句柄实现（SET NX + Lua + Watchdog 自动续期）
/// </summary>
internal sealed class DistributedLock : IDistributedLock
{
    private readonly IDatabase _db;
    private readonly string _prefixedKey;
    private readonly ILogger? _logger;
    private readonly Timer? _renewTimer;
    private readonly CancellationTokenSource _lockLostCts;
    private volatile bool _disposed;
    private volatile bool _isAcquired;

    /// <summary>释放锁的 Lua 脚本：仅当 value 匹配时才删除 Key（原子操作）</summary>
    private const string ReleaseLuaScript = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('del', KEYS[1])
        else
            return 0
        end
        """;

    /// <summary>续期锁的 Lua 脚本：仅当 value 匹配时才延长过期时间（原子操作）</summary>
    private const string ExtendLuaScript = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('pexpire', KEYS[1], ARGV[2])
        else
            return 0
        end
        """;

    internal DistributedLock(
        IDatabase db,
        string key,
        string prefixedKey,
        string value,
        TimeSpan expiry,
        TimeSpan? renewInterval,
        ILogger? logger)
    {
        _db = db;
        _prefixedKey = prefixedKey;
        _logger = logger;
        _lockLostCts = new CancellationTokenSource();
        _isAcquired = true;

        Key = key;
        Value = value;
        Expiry = expiry;
        AcquiredAtUtc = DateTime.UtcNow;

        if (renewInterval is { } interval && interval > TimeSpan.Zero)
        {
            _renewTimer = new Timer(
                RenewCallback,
                null,
                interval,
                interval);
        }
    }

    /// <inheritdoc />
    public string Key { get; }

    /// <inheritdoc />
    public string Value { get; }

    /// <inheritdoc />
    public bool IsAcquired => _isAcquired && !_disposed;

    /// <inheritdoc />
    public DateTime AcquiredAtUtc { get; }

    /// <inheritdoc />
    public TimeSpan Expiry { get; }

    /// <inheritdoc />
    public CancellationToken LockLostToken => _lockLostCts.Token;

    /// <inheritdoc />
    public event Action<IDistributedLock>? LockLost;

    /// <inheritdoc />
    public async Task<bool> ExtendAsync(TimeSpan expiry)
    {
        if (_disposed || !_isAcquired) return false;

        var result = await _db.ScriptEvaluateAsync(
            ExtendLuaScript,
            keys: [(RedisKey)_prefixedKey],
            values: [Value, (long)expiry.TotalMilliseconds]);

        var success = (long)result == 1;
        if (!success)
        {
            OnLockLost();
        }
        return success;
    }

    /// <inheritdoc />
    public async Task<bool> ReleaseAsync()
    {
        if (_disposed || !_isAcquired) return false;

        var result = await _db.ScriptEvaluateAsync(
            ReleaseLuaScript,
            keys: [(RedisKey)_prefixedKey],
            values: [Value]);

        _isAcquired = false;
        return (long)result == 1;
    }

    private void OnLockLost()
    {
        if (!_isAcquired) return;
        _isAcquired = false;

        try { _lockLostCts.Cancel(); }
        catch { /* CancellationTokenSource 已释放时忽略 */ }

        try { LockLost?.Invoke(this); }
        catch { /* 事件回调异常不应影响锁内部逻辑 */ }
    }

    private async void RenewCallback(object? state)
    {
        if (_disposed || !_isAcquired) return;

        try
        {
            var success = await ExtendAsync(Expiry);
            if (!success)
            {
                _logger?.LogWarning("分布式锁 Watchdog 续期失败，锁已丢失: {Key}", Key);
                _renewTimer?.Change(Timeout.Infinite, Timeout.Infinite);
            }
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "分布式锁 Watchdog 续期异常: {Key}", Key);
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;

        if (_renewTimer != null)
        {
            await _renewTimer.DisposeAsync();
        }

        if (_isAcquired)
        {
            try
            {
                await ReleaseAsync();
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(ex, "分布式锁释放异常（Dispose 期间）: {Key}", Key);
            }
        }

        _disposed = true;
        _lockLostCts.Dispose();
    }
}
