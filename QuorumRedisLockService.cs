using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace GaoXinLibrary.Redis;

internal sealed class QuorumRedisLockService : IQuorumRedisLockService, IDisposable
{
    private readonly IReadOnlyList<IConnectionMultiplexer> _connections;
    private readonly QuorumRedisLockOptions _options;
    private readonly ILogger<QuorumRedisLockService> _logger;

    public QuorumRedisLockService(
        IEnumerable<IConnectionMultiplexer> connections,
        IOptions<QuorumRedisLockOptions> options,
        ILogger<QuorumRedisLockService> logger)
    {
        _connections = connections.ToArray();
        _options = options.Value;
        _logger = logger;
    }

    public async Task<IQuorumDistributedLock?> AcquireLockAsync(
        string key,
        TimeSpan expiry,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var value = Guid.NewGuid().ToString("N");
        var prefixedKey = PrefixKey(key);
        var quorumThreshold = (_connections.Count / 2) + 1;
        var startedAt = DateTimeOffset.UtcNow;
        var acquiredDatabases = new List<IDatabase>(_connections.Count);

        foreach (var connection in _connections)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var database = connection.GetDatabase(_options.DatabaseIndex);
            try
            {
                if (await database.StringSetAsync(prefixedKey, value, expiry, When.NotExists))
                {
                    acquiredDatabases.Add(database);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Quorum 分布式锁获取节点异常: {Key}", key);
            }
        }

        var elapsed = DateTimeOffset.UtcNow - startedAt;
        var validity = expiry - elapsed;
        if (acquiredDatabases.Count >= quorumThreshold && validity > TimeSpan.Zero)
        {
            return new QuorumDistributedLock(
                acquiredDatabases,
                prefixedKey,
                key,
                value,
                quorumThreshold,
                validity,
                _logger);
        }

        await ReleasePartialAsync(acquiredDatabases, prefixedKey, value);
        return null;
    }

    public async Task ExecuteWithLockAsync(
        string key,
        TimeSpan expiry,
        Func<CancellationToken, Task> action,
        CancellationToken cancellationToken = default)
    {
        await using var lockHandle = await AcquireLockAsync(key, expiry, cancellationToken);
        if (lockHandle is null)
            throw new InvalidOperationException($"无法获取 quorum 分布式锁: {key}");

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken, lockHandle.LockLostToken);
        await action(linkedCts.Token);
    }

    public async Task<T> ExecuteWithLockAsync<T>(
        string key,
        TimeSpan expiry,
        Func<CancellationToken, Task<T>> func,
        CancellationToken cancellationToken = default)
    {
        await using var lockHandle = await AcquireLockAsync(key, expiry, cancellationToken);
        if (lockHandle is null)
            throw new InvalidOperationException($"无法获取 quorum 分布式锁: {key}");

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken, lockHandle.LockLostToken);
        return await func(linkedCts.Token);
    }

    public void Dispose()
    {
        foreach (var connection in _connections)
        {
            connection.Dispose();
        }
    }

    private RedisKey PrefixKey(string key) =>
        string.IsNullOrEmpty(_options.KeyPrefix) ? key : $"{_options.KeyPrefix}{key}";

    private async Task ReleasePartialAsync(IEnumerable<IDatabase> databases, RedisKey key, RedisValue value)
    {
        const string luaScript = """
            if redis.call('get', KEYS[1]) == ARGV[1] then
                return redis.call('del', KEYS[1])
            else
                return 0
            end
            """;

        foreach (var database in databases)
        {
            try
            {
                await database.ScriptEvaluateAsync(luaScript, keys: [key], values: [value]);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Quorum 分布式锁回滚节点异常: {Key}", key);
            }
        }
    }
}
