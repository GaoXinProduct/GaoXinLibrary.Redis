using Microsoft.Extensions.Diagnostics.HealthChecks;
using StackExchange.Redis;

namespace GaoXinLibrary.Redis;

/// <summary>
/// Redis 健康检查，验证连接是否可用
/// </summary>
internal sealed class RedisHealthCheck : IHealthCheck
{
    private readonly IConnectionMultiplexer _connection;

    public RedisHealthCheck(IConnectionMultiplexer connection)
    {
        _connection = connection;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        try
        {
            if (!_connection.IsConnected)
                return HealthCheckResult.Unhealthy("Redis 连接已断开");

            var db = _connection.GetDatabase();
            var pong = await db.PingAsync();

            return HealthCheckResult.Healthy($"Redis 连接正常（Ping: {pong.TotalMilliseconds:F1}ms）");
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy("Redis 连接失败", ex);
        }
    }
}
