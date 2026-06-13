using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using Xunit;

namespace GaoXinLibrary.Redis.Tests;

public sealed class DistributedLockTests
{
    [Fact]
    public async Task DisposeAsync_ReleasesOwnedLock()
    {
        var database = RedisProxy<IDatabase>.Create(out var databaseProxy);
        var releaseCount = 0;

        databaseProxy.On(nameof(IDatabase.ScriptEvaluateAsync), _ =>
        {
            releaseCount++;
            return Task.FromResult(RedisResult.Create(1));
        });

        var lockHandle = new DistributedLock(
            database,
            "resource",
            "prefix:resource",
            "owner-token",
            TimeSpan.FromSeconds(30),
            renewInterval: null,
            NullLogger.Instance);

        await lockHandle.DisposeAsync();

        Assert.Equal(1, releaseCount);
        Assert.Contains(databaseProxy.Calls, call =>
            call.Name == nameof(IDatabase.ScriptEvaluateAsync) &&
            call.Arguments[1] is RedisKey[] keys &&
            keys.Length == 1 &&
            keys[0] == "prefix:resource");
    }
}
