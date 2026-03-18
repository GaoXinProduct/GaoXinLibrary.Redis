using System.ComponentModel.DataAnnotations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using StackExchange.Redis;

namespace GaoXinLibrary.Redis;

/// <summary>
/// DI 注入扩展方法
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// 注册 Redis 服务（连接管理、IRedisService）
    /// </summary>
    /// <param name="services">服务集合</param>
    /// <param name="configure">配置委托</param>
    public static IServiceCollection AddRedisService(this IServiceCollection services, Action<RedisOptions> configure)
    {
        var options = new RedisOptions();
        configure(options);

        // Fail-Fast 校验
        Validator.ValidateObject(options, new ValidationContext(options), validateAllProperties: true);

        if (string.IsNullOrWhiteSpace(options.ConnectionString) && string.IsNullOrWhiteSpace(options.Host))
            throw new ValidationException("Redis ConnectionString 或 Host 必须至少配置一个");

        services.Configure(configure);

        // 注册 IConnectionMultiplexer（Singleton）
        services.TryAddSingleton<IConnectionMultiplexer>(_ =>
        {
            var connectionString = options.BuildConnectionString();
            return ConnectionMultiplexer.Connect(connectionString);
        });

        // 注册 IRedisService（Singleton）
        services.TryAddSingleton<IRedisService, RedisService>();

        return services;
    }

    /// <summary>
    /// 注册 Redis 服务（通过连接字符串）
    /// </summary>
    /// <param name="services">服务集合</param>
    /// <param name="connectionString">Redis 连接字符串</param>
    public static IServiceCollection AddRedisService(this IServiceCollection services, string connectionString)
    {
        return services.AddRedisService(options => options.ConnectionString = connectionString);
    }

    /// <summary>
    /// 注册 Redis 健康检查，可通过 ASP.NET Core 的 /health 端点检测 Redis 连接状态
    /// </summary>
    /// <param name="services">服务集合</param>
    /// <param name="name">健康检查名称，默认 "redis"</param>
    /// <param name="tags">健康检查标签</param>
    public static IServiceCollection AddRedisHealthCheckService(
        this IServiceCollection services, string name = "redis", params string[] tags)
    {
        services.AddHealthChecks()
            .Add(new Microsoft.Extensions.Diagnostics.HealthChecks.HealthCheckRegistration(
                name,
                sp => new RedisHealthCheck(sp.GetRequiredService<IConnectionMultiplexer>()),
                failureStatus: Microsoft.Extensions.Diagnostics.HealthChecks.HealthStatus.Unhealthy,
                tags));
        return services;
    }
}
