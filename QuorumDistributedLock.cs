using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace GaoXinLibrary.Redis;

internal sealed class QuorumDistributedLock : IQuorumDistributedLock
{
    private readonly IReadOnlyList<IDatabase> _databases;
    private readonly RedisKey _prefixedKey;
    private readonly ILogger? _logger;
    private readonly CancellationTokenSource _lockLostCts = new();
    private volatile bool _disposed;
    private volatile bool _isAcquired = true;

    private const string ReleaseLuaScript = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('del', KEYS[1])
        else
            return 0
        end
        """;

    private const string ExtendLuaScript = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('pexpire', KEYS[1], ARGV[2])
        else
            return 0
        end
        """;

    internal QuorumDistributedLock(
        IReadOnlyList<IDatabase> databases,
        RedisKey prefixedKey,
        string key,
        string value,
        int quorumThreshold,
        TimeSpan validity,
        ILogger? logger)
    {
        _databases = databases;
        _prefixedKey = prefixedKey;
        _logger = logger;
        Key = key;
        Value = value;
        QuorumThreshold = quorumThreshold;
        Validity = validity;
    }

    public string Key { get; }
    public string Value { get; }
    public bool IsAcquired => _isAcquired && !_disposed;
    public int AcquiredNodeCount => _databases.Count;
    public int QuorumThreshold { get; }
    public TimeSpan Validity { get; }
    public CancellationToken LockLostToken => _lockLostCts.Token;
    public event Action<IQuorumDistributedLock>? LockLost;

    public async Task<bool> ExtendAsync(TimeSpan expiry)
    {
        if (_disposed || !_isAcquired) return false;

        var successCount = 0;
        foreach (var database in _databases)
        {
            try
            {
                var result = await database.ScriptEvaluateAsync(
                    ExtendLuaScript,
                    keys: [_prefixedKey],
                    values: [Value, (long)expiry.TotalMilliseconds]);
                if ((long)result == 1) successCount++;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(ex, "Quorum 分布式锁续期节点异常: {Key}", Key);
            }
        }

        if (successCount >= QuorumThreshold) return true;

        OnLockLost();
        return false;
    }

    public async Task<bool> ReleaseAsync()
    {
        if (_disposed || !_isAcquired) return false;

        var successCount = 0;
        foreach (var database in _databases)
        {
            try
            {
                var result = await database.ScriptEvaluateAsync(
                    ReleaseLuaScript,
                    keys: [_prefixedKey],
                    values: [Value]);
                if ((long)result == 1) successCount++;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(ex, "Quorum 分布式锁释放节点异常: {Key}", Key);
            }
        }

        _isAcquired = false;
        return successCount >= QuorumThreshold;
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;

        if (_isAcquired)
        {
            await ReleaseAsync();
        }

        _disposed = true;
        _lockLostCts.Dispose();
    }

    private void OnLockLost()
    {
        if (!_isAcquired) return;
        _isAcquired = false;

        try { _lockLostCts.Cancel(); }
        catch { }

        try { LockLost?.Invoke(this); }
        catch { }
    }
}
