using System.ComponentModel.DataAnnotations;

namespace GaoXinLibrary.Redis;

/// <summary>
/// Redis 连接配置
/// </summary>
public class RedisOptions
{
    /// <summary>连接字符串（如 "localhost:6379,password=xxx"），与 Host/Port 二选一</summary>
    public string? ConnectionString { get; set; }

    /// <summary>主机名（当 ConnectionString 为空时使用）</summary>
    public string Host { get; set; } = "localhost";

    /// <summary>端口（当 ConnectionString 为空时使用）</summary>
    [Range(1, 65535, ErrorMessage = "Redis Port 必须在 1-65535 范围内")]
    public int Port { get; set; } = 6379;

    /// <summary>密码（可选）</summary>
    public string? Password { get; set; }

    /// <summary>默认数据库索引</summary>
    [Range(0, 15, ErrorMessage = "Redis DatabaseIndex 必须在 0-15 范围内")]
    public int DatabaseIndex { get; set; } = 0;

    /// <summary>连接超时（毫秒，默认 5000）</summary>
    [Range(100, 300000, ErrorMessage = "Redis ConnectTimeout 必须在 100-300000 范围内")]
    public int ConnectTimeout { get; set; } = 5000;

    /// <summary>同步操作超时（毫秒，默认 5000）</summary>
    [Range(100, 300000, ErrorMessage = "Redis SyncTimeout 必须在 100-300000 范围内")]
    public int SyncTimeout { get; set; } = 5000;

    /// <summary>异步操作超时（毫秒，默认 5000）</summary>
    [Range(100, 300000, ErrorMessage = "Redis AsyncTimeout 必须在 100-300000 范围内")]
    public int AsyncTimeout { get; set; } = 5000;

    /// <summary>是否允许管理员命令（如 FLUSHDB、CONFIG 等，默认 false）</summary>
    public bool AllowAdmin { get; set; }

    /// <summary>是否启用 SSL（默认 false）</summary>
    public bool Ssl { get; set; }

    /// <summary>连接失败时是否中止（默认 false，设为 false 则允许后续重连）</summary>
    public bool AbortOnConnectFail { get; set; }

    /// <summary>客户端名称（用于 Redis CLIENT LIST 识别）</summary>
    public string? ClientName { get; set; }

    /// <summary>键前缀（全局自动为所有 Key 添加前缀）</summary>
    public string? KeyPrefix { get; set; }

    /// <summary>
    /// 构建 StackExchange.Redis 配置
    /// </summary>
    internal string BuildConnectionString()
    {
        if (!string.IsNullOrWhiteSpace(ConnectionString))
            return ConnectionString;

        var parts = new List<string> { $"{Host}:{Port}" };

        if (!string.IsNullOrWhiteSpace(Password))
            parts.Add($"password={Password}");

        parts.Add($"defaultDatabase={DatabaseIndex}");
        parts.Add($"connectTimeout={ConnectTimeout}");
        parts.Add($"syncTimeout={SyncTimeout}");
        parts.Add($"asyncTimeout={AsyncTimeout}");
        parts.Add($"allowAdmin={AllowAdmin}");
        parts.Add($"ssl={Ssl}");
        parts.Add($"abortConnect={AbortOnConnectFail}");

        if (!string.IsNullOrWhiteSpace(ClientName))
            parts.Add($"name={ClientName}");

        return string.Join(",", parts);
    }
}
