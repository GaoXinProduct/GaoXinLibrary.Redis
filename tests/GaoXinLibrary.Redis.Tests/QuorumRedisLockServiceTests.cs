using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using Xunit;

namespace GaoXinLibrary.Redis.Tests;

public sealed class QuorumRedisLockServiceTests
{
    [Fact]
    public async Task AcquireLockAsync_ReturnsHandleWhenMajorityNodesAcquire()
    {
        var service = CreateService([true, true, false], out var nodes);

        await using var lockHandle = await service.AcquireLockAsync("resource", TimeSpan.FromSeconds(30));

        Assert.NotNull(lockHandle);
        Assert.Equal(2, lockHandle.AcquiredNodeCount);
        Assert.Equal(2, lockHandle.QuorumThreshold);
        Assert.Equal(3, nodes.Sum(node => node.StringSetCount));
    }

    [Fact]
    public async Task AcquireLockAsync_ReleasesPartialLocksWhenMajorityFails()
    {
        var service = CreateService([true, false, false], out var nodes);

        await using var lockHandle = await service.AcquireLockAsync("resource", TimeSpan.FromSeconds(30));

        Assert.Null(lockHandle);
        Assert.Equal(1, nodes.Sum(node => node.ReleaseCount));
    }

    [Fact]
    public async Task DisposeAsync_ReleasesAcquiredQuorumNodes()
    {
        var service = CreateService([true, true, false], out var nodes);

        var lockHandle = await service.AcquireLockAsync("resource", TimeSpan.FromSeconds(30));
        Assert.NotNull(lockHandle);

        await lockHandle.DisposeAsync();

        Assert.Equal(2, nodes.Sum(node => node.ReleaseCount));
    }

    [Fact]
    public async Task ExtendAsync_ReturnsFalseAndCancelsLockWhenQuorumIsLost()
    {
        var service = CreateService([true, true, true], out var nodes);
        await using var lockHandle = await service.AcquireLockAsync("resource", TimeSpan.FromSeconds(30));
        Assert.NotNull(lockHandle);
        nodes[0].ExtendResult = true;
        nodes[1].ExtendResult = false;
        nodes[2].ExtendResult = false;

        var extended = await lockHandle.ExtendAsync(TimeSpan.FromSeconds(30));

        Assert.False(extended);
        Assert.False(lockHandle.IsAcquired);
        Assert.True(lockHandle.LockLostToken.IsCancellationRequested);
    }

    private static QuorumRedisLockService CreateService(bool[] acquireResults, out QuorumNode[] nodes)
    {
        nodes = acquireResults.Select((acquireResult, index) => new QuorumNode(index, acquireResult)).ToArray();
        return new QuorumRedisLockService(
            nodes.Select(node => node.Connection),
            Options.Create(new QuorumRedisLockOptions { KeyPrefix = "app:" }),
            NullLogger<QuorumRedisLockService>.Instance);
    }

    private sealed class QuorumNode
    {
        public QuorumNode(int index, bool acquireResult)
        {
            Database = RedisProxy<IDatabase>.Create(out var databaseProxy);
            Connection = RedisProxy<IConnectionMultiplexer>.Create(out var connectionProxy);

            databaseProxy.On(nameof(IDatabase.StringSetAsync), args =>
            {
                StringSetCount++;
                LastKey = (RedisKey)args[0]!;
                LastValue = (RedisValue)args[1]!;
                return Task.FromResult(acquireResult);
            });
            databaseProxy.On(nameof(IDatabase.ScriptEvaluateAsync), args =>
            {
                var values = (RedisValue[])args[2]!;
                if (values.Length == 1)
                {
                    ReleaseCount++;
                    return Task.FromResult(RedisResult.Create(1));
                }

                ExtendCount++;
                return Task.FromResult(RedisResult.Create(ExtendResult ? 1 : 0));
            });
            connectionProxy.On(nameof(IConnectionMultiplexer.GetDatabase), _ => Database);
            Index = index;
        }

        public int Index { get; }
        public IConnectionMultiplexer Connection { get; }
        public IDatabase Database { get; }
        public RedisKey LastKey { get; private set; }
        public RedisValue LastValue { get; private set; }
        public int StringSetCount { get; private set; }
        public int ReleaseCount { get; private set; }
        public int ExtendCount { get; private set; }
        public bool ExtendResult { get; set; } = true;
    }
}
