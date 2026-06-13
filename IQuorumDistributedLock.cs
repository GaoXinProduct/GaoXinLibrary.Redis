namespace GaoXinLibrary.Redis;

/// <summary>
/// 多 Redis 独立主节点 quorum 分布式锁句柄。
/// </summary>
public interface IQuorumDistributedLock : IAsyncDisposable
{
    /// <summary>锁的 Key（不含全局前缀）</summary>
    string Key { get; }

    /// <summary>锁的唯一标识值</summary>
    string Value { get; }

    /// <summary>锁是否仍然达到 quorum 持有状态</summary>
    bool IsAcquired { get; }

    /// <summary>成功获取锁的节点数</summary>
    int AcquiredNodeCount { get; }

    /// <summary>quorum 阈值</summary>
    int QuorumThreshold { get; }

    /// <summary>锁的剩余有效时间</summary>
    TimeSpan Validity { get; }

    /// <summary>锁丢失时取消的令牌</summary>
    CancellationToken LockLostToken { get; }

    /// <summary>锁丢失事件</summary>
    event Action<IQuorumDistributedLock>? LockLost;

    /// <summary>在已获取节点上续期，成功节点数低于 quorum 时视为锁丢失。</summary>
    Task<bool> ExtendAsync(TimeSpan expiry);

    /// <summary>在已获取节点上释放锁。</summary>
    Task<bool> ReleaseAsync();
}
