namespace GaoXinLibrary.Redis;

/// <summary>
/// 多 Redis 独立主节点 quorum 分布式锁服务。
/// </summary>
public interface IQuorumRedisLockService
{
    /// <summary>尝试获取 quorum 分布式锁。</summary>
    Task<IQuorumDistributedLock?> AcquireLockAsync(
        string key,
        TimeSpan expiry,
        CancellationToken cancellationToken = default);

    /// <summary>在 quorum 分布式锁保护下执行操作。</summary>
    Task ExecuteWithLockAsync(
        string key,
        TimeSpan expiry,
        Func<CancellationToken, Task> action,
        CancellationToken cancellationToken = default);

    /// <summary>在 quorum 分布式锁保护下执行操作并返回结果。</summary>
    Task<T> ExecuteWithLockAsync<T>(
        string key,
        TimeSpan expiry,
        Func<CancellationToken, Task<T>> func,
        CancellationToken cancellationToken = default);
}
