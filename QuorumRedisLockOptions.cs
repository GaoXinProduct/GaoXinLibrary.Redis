using System.ComponentModel.DataAnnotations;

namespace GaoXinLibrary.Redis;

/// <summary>
/// 多 Redis 独立主节点 quorum 锁配置。
/// </summary>
public sealed class QuorumRedisLockOptions
{
    /// <summary>独立 Redis 主节点连接字符串。</summary>
    [MinLength(3, ErrorMessage = "Quorum Redis 节点数至少为 3")]
    public string[] ConnectionStrings { get; set; } = [];

    /// <summary>默认数据库索引。</summary>
    [Range(0, 15, ErrorMessage = "Redis DatabaseIndex 必须在 0-15 范围内")]
    public int DatabaseIndex { get; set; }

    /// <summary>全局 Key 前缀。</summary>
    public string? KeyPrefix { get; set; }
}
