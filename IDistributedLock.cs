namespace GaoXinLibrary.Redis;

/// <summary>
/// 单 Redis 实例分布式锁句柄，支持自动续期（Watchdog）与安全释放。
/// <para>基于 SET NX 互斥、唯一标识值、Lua 原子释放/续期和自动续期；不等同于多节点 quorum Redlock。</para>
/// <para>使用 <c>await using</c> 确保锁在作用域结束时自动释放。</para>
/// </summary>
public interface IDistributedLock : IAsyncDisposable
{
    /// <summary>锁的 Key（不含全局前缀）</summary>
    string Key { get; }

    /// <summary>锁的唯一标识值（用于安全释放，防止误删他人持有的锁）</summary>
    string Value { get; }

    /// <summary>锁是否仍然被当前持有者持有</summary>
    bool IsAcquired { get; }

    /// <summary>锁的获取时间（UTC）</summary>
    DateTime AcquiredAtUtc { get; }

    /// <summary>锁的过期时长</summary>
    TimeSpan Expiry { get; }

    /// <summary>
    /// 当锁丢失时会被取消的 CancellationToken。
    /// <para>可传递给业务操作，以便在锁丢失时及时中止。</para>
    /// </summary>
    CancellationToken LockLostToken { get; }

    /// <summary>
    /// 锁丢失事件（自动续期失败或手动续期失败时触发）。
    /// <para>事件回调在线程池线程上执行，请勿在回调中执行长时间阻塞操作。</para>
    /// </summary>
    event Action<IDistributedLock>? LockLost;

    /// <summary>
    /// 手动续期锁（原子操作，仅当 value 匹配时才延长过期时间）。
    /// <para>通常由 Watchdog 自动完成，仅在需要手动控制续期时调用。</para>
    /// </summary>
    /// <param name="expiry">新的过期时长</param>
    /// <returns>续期是否成功，失败表示锁已丢失</returns>
    Task<bool> ExtendAsync(TimeSpan expiry);

    /// <summary>
    /// 手动释放锁（原子操作，仅当 value 匹配时才删除 Key）。
    /// <para>通常由 <see cref="IAsyncDisposable.DisposeAsync"/> 自动完成。</para>
    /// </summary>
    /// <returns>释放是否成功</returns>
    Task<bool> ReleaseAsync();
}
