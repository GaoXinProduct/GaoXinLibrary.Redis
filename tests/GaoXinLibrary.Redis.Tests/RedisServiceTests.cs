using System.Net;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using Xunit;

namespace GaoXinLibrary.Redis.Tests;

public sealed class RedisServiceTests
{
    private static readonly EndPoint FirstEndpoint = new DnsEndPoint("redis-1", 6379);
    private static readonly EndPoint SecondEndpoint = new DnsEndPoint("redis-2", 6379);

    [Fact]
    public async Task ListInsertAsync_WhenInsertBeforeFalse_InsertsAfterPivot()
    {
        var service = CreateService(out var databaseProxy);

        await service.ListInsertAsync("queue", "pivot", "value", insertBefore: false);

        Assert.Contains(databaseProxy.Calls, call => call.Name == nameof(IDatabase.ListInsertAfterAsync));
        Assert.DoesNotContain(databaseProxy.Calls, call => call.Name == nameof(IDatabase.ListInsertBeforeAsync));
    }

    [Fact]
    public async Task StringRoundTrip_UsesConfiguredPrefix()
    {
        var service = CreateService(out var databaseProxy);
        RedisKey writtenKey = default;
        RedisValue writtenValue = default;

        databaseProxy.On(nameof(IDatabase.StringSetAsync), args =>
        {
            writtenKey = (RedisKey)args[0]!;
            writtenValue = (RedisValue)args[1]!;
            return Task.FromResult(true);
        });
        databaseProxy.On(nameof(IDatabase.StringGetAsync), args =>
        {
            Assert.Equal("app:name", (RedisKey)args[0]!);
            return Task.FromResult(writtenValue);
        });

        await service.SetStringAsync("name", "gaoxin");
        var value = await service.GetStringAsync("name");

        Assert.Equal("app:name", writtenKey);
        Assert.Equal("gaoxin", value);
    }

    [Fact]
    public async Task KeyRandomAsync_StripsConfiguredPrefix()
    {
        var service = CreateService(out var databaseProxy);
        databaseProxy.On(nameof(IDatabase.ExecuteAsync), _ => Task.FromResult(RedisResult.Create((RedisValue)"app:random")));

        var key = await service.KeyRandomAsync();

        Assert.Equal("random", key);
    }

    [Fact]
    public async Task ScanKeysAsync_ScansAllEndpointsAndRemovesDuplicates()
    {
        var service = CreateServiceWithServers(
            [FirstEndpoint, SecondEndpoint],
            out _,
            new Dictionary<EndPoint, RedisKey[]>
            {
                [FirstEndpoint] = ["app:first", "app:shared"],
                [SecondEndpoint] = ["app:second", "app:shared"]
            });

        var keys = await service.ScanKeysAsync("*").ToArrayAsync();

        Assert.Equal(["first", "shared", "second"], keys);
    }

    [Fact]
    public async Task DeleteByPatternAsync_DeletesScannedKeysWithoutKeysCommand()
    {
        var service = CreateServiceWithServers(
            [FirstEndpoint],
            out var databaseProxy,
            new Dictionary<EndPoint, RedisKey[]>
            {
                [FirstEndpoint] = ["app:first", "app:second"]
            });
        RedisKey[] deletedKeys = [];

        databaseProxy.On(nameof(IDatabase.KeyDeleteAsync), args =>
        {
            deletedKeys = (RedisKey[])args[0]!;
            return Task.FromResult(2L);
        });

        var deleted = await service.DeleteByPatternAsync("*");

        Assert.Equal(2, deleted);
        Assert.Equal(["app:first", "app:second"], deletedKeys.Select(key => key.ToString()).ToArray());
        Assert.DoesNotContain(databaseProxy.Calls, call => call.Name == nameof(IDatabase.ScriptEvaluateAsync));
        Assert.DoesNotContain(databaseProxy.Calls, call =>
            call.Name == nameof(IDatabase.ExecuteAsync) &&
            call.Arguments.Any(argument => string.Equals(argument?.ToString(), "KEYS", StringComparison.OrdinalIgnoreCase)));
    }

    [Fact]
    public async Task HashRoundTrip_UsesInvariantValuesAndNullableEnums()
    {
        var service = CreateService(out var databaseProxy);
        HashEntry[] writtenEntries = [];

        databaseProxy.On(nameof(IDatabase.HashSetAsync), args =>
        {
            writtenEntries = (HashEntry[])args[1]!;
            return Task.CompletedTask;
        });
        databaseProxy.On(nameof(IDatabase.HashGetAllAsync), _ => Task.FromResult(writtenEntries));

        var value = new HashModel
        {
            DecimalValue = 1234.56m,
            DoubleValue = 12.5,
            Timestamp = new DateTime(2026, 6, 13, 8, 30, 15, DateTimeKind.Utc),
            Offset = new DateTimeOffset(2026, 6, 13, 16, 30, 15, TimeSpan.FromHours(8)),
            Id = Guid.Parse("11111111-2222-3333-4444-555555555555"),
            State = HashState.Ready,
            OptionalState = HashState.Done
        };

        await service.HashSetAsync("hash", value);
        var roundTrip = await service.HashGetAsync<HashModel>("hash");

        Assert.NotNull(roundTrip);
        Assert.Equal(value.DecimalValue, roundTrip.DecimalValue);
        Assert.Equal(value.DoubleValue, roundTrip.DoubleValue);
        Assert.Equal(value.Timestamp, roundTrip.Timestamp);
        Assert.Equal(value.Offset, roundTrip.Offset);
        Assert.Equal(value.Id, roundTrip.Id);
        Assert.Equal(value.State, roundTrip.State);
        Assert.Equal(value.OptionalState, roundTrip.OptionalState);
        Assert.Contains(writtenEntries, entry => entry.Name == nameof(HashModel.Timestamp) && entry.Value.ToString() == value.Timestamp.ToString("O"));
        Assert.Contains(writtenEntries, entry => entry.Name == nameof(HashModel.Offset) && entry.Value.ToString() == value.Offset.ToString("O"));
    }

    private static RedisService CreateService(out RedisProxy<IDatabase> databaseProxy)
    {
        var database = RedisProxy<IDatabase>.Create(out databaseProxy);
        var connection = RedisProxy<IConnectionMultiplexer>.Create(out var connectionProxy);
        connectionProxy.On(nameof(IConnectionMultiplexer.GetDatabase), _ => database);

        return new RedisService(
            connection,
            Options.Create(new RedisOptions { KeyPrefix = "app:" }),
            NullLogger<RedisService>.Instance);
    }

    private static RedisService CreateServiceWithServers(
        EndPoint[] endpoints,
        out RedisProxy<IDatabase> databaseProxy,
        IReadOnlyDictionary<EndPoint, RedisKey[]> keysByEndpoint)
    {
        var database = RedisProxy<IDatabase>.Create(out databaseProxy);
        var connection = RedisProxy<IConnectionMultiplexer>.Create(out var connectionProxy);
        connectionProxy.On(nameof(IConnectionMultiplexer.GetDatabase), _ => database);
        connectionProxy.On(nameof(IConnectionMultiplexer.GetEndPoints), _ => endpoints);
        connectionProxy.On(nameof(IConnectionMultiplexer.GetServer), args =>
        {
            var endpoint = (EndPoint)args[0]!;
            var server = RedisProxy<IServer>.Create(out var serverProxy);
            serverProxy.On(nameof(IServer.KeysAsync), _ => keysByEndpoint[endpoint].ToAsyncEnumerable());
            return server;
        });

        return new RedisService(
            connection,
            Options.Create(new RedisOptions { KeyPrefix = "app:" }),
            NullLogger<RedisService>.Instance);
    }

    private sealed class HashModel
    {
        public decimal DecimalValue { get; set; }
        public double DoubleValue { get; set; }
        public DateTime Timestamp { get; set; }
        public DateTimeOffset Offset { get; set; }
        public Guid Id { get; set; }
        public HashState State { get; set; }
        public HashState? OptionalState { get; set; }
    }

    private enum HashState
    {
        Ready = 1,
        Done = 2
    }
}
