using System.Linq.Expressions;
using System.Net;
using System.Runtime.CompilerServices;
using System.Globalization;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace GaoXinLibrary.Redis;

/// <summary>
/// Redis 服务实现
/// </summary>
internal sealed class RedisService : IRedisService, IDisposable
{
    private readonly IDatabase _db;
    private readonly IConnectionMultiplexer _connection;
    private readonly ILogger<RedisService> _logger;
    private readonly string? _keyPrefix;

    private static readonly JsonSerializerOptions _jsonOptions = new()
    {
        PropertyNamingPolicy = null,
        WriteIndented = false,
        PropertyNameCaseInsensitive = true
    };

    public RedisService(
        IConnectionMultiplexer connection,
        IOptions<RedisOptions> options,
        ILogger<RedisService> logger)
    {
        _connection = connection;
        _db = connection.GetDatabase(options.Value.DatabaseIndex);
        _logger = logger;
        _keyPrefix = options.Value.KeyPrefix;
    }

    private string PrefixKey(string key) =>
        string.IsNullOrEmpty(_keyPrefix) ? key : $"{_keyPrefix}{key}";

    private RedisKey PrefixRedisKey(string key) => (RedisKey)PrefixKey(key);

    private string StripKeyPrefix(string key) =>
        !string.IsNullOrEmpty(_keyPrefix) && key.StartsWith(_keyPrefix, StringComparison.Ordinal)
            ? key[_keyPrefix.Length..]
            : key;

    private RedisValue ToRedisValue<T>(T value) =>
        value is string s ? s : JsonSerializer.Serialize(value, _jsonOptions);

    private T? FromRedisValue<T>(RedisValue value)
    {
        if (value.IsNull) return default;
        if (typeof(T) == typeof(string)) return (T)(object)value.ToString();
        return JsonSerializer.Deserialize<T>(value.ToString(), _jsonOptions);
    }

    private IServer GetServer(EndPoint? endpoint = null)
    {
        endpoint ??= _connection.GetEndPoints().First();
        return _connection.GetServer(endpoint);
    }

    // ==================== 基础 Key 操作 ====================

    /// <inheritdoc />
    public IDatabase GetDatabase() => _db;

    /// <inheritdoc />
    public IConnectionMultiplexer GetConnectionMultiplexer() => _connection;

    /// <inheritdoc />
    public async Task<bool> KeyExistsAsync(string key) =>
        await _db.KeyExistsAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<bool> DeleteAsync(string key) =>
        await _db.KeyDeleteAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<long> DeleteAsync(params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        return await _db.KeyDeleteAsync(redisKeys);
    }

    /// <inheritdoc />
    public async Task<long> DeleteByPatternAsync(string pattern)
    {
        const int batchSize = 500;
        var deleted = 0L;
        var batch = new List<RedisKey>(batchSize);

        await foreach (var key in ScanPrefixedRedisKeysAsync(pattern, pageSize: 250))
        {
            batch.Add(key);
            if (batch.Count < batchSize) continue;

            deleted += await _db.KeyDeleteAsync(batch.ToArray());
            batch.Clear();
        }

        if (batch.Count > 0)
        {
            deleted += await _db.KeyDeleteAsync(batch.ToArray());
        }

        return deleted;
    }

    /// <inheritdoc />
    public IAsyncEnumerable<string> ScanKeysAsync(string pattern, int pageSize = 250)
        => ScanKeysAsyncCore(pattern, pageSize);

    private async IAsyncEnumerable<string> ScanKeysAsyncCore(
        string pattern, int pageSize, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await foreach (var key in ScanPrefixedRedisKeysAsync(pattern, pageSize, cancellationToken))
        {
            yield return StripKeyPrefix(key.ToString());
        }
    }

    private async IAsyncEnumerable<RedisKey> ScanPrefixedRedisKeysAsync(
        string pattern, int pageSize, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var prefixedPattern = PrefixKey(pattern);
        var seen = new HashSet<string>(StringComparer.Ordinal);

        foreach (var endpoint in _connection.GetEndPoints())
        {
            var server = _connection.GetServer(endpoint);
            await foreach (var key in server.KeysAsync(
                database: _db.Database, pattern: prefixedPattern, pageSize: pageSize).WithCancellation(cancellationToken))
            {
                if (seen.Add(key.ToString()))
                {
                    yield return key;
                }
            }
        }
    }

    /// <inheritdoc />
    public async Task<bool> KeyExpireAsync(string key, TimeSpan expiry) =>
        await _db.KeyExpireAsync(PrefixKey(key), expiry);

    /// <inheritdoc />
    public async Task<bool> KeyExpireAtAsync(string key, DateTime expireAt) =>
        await _db.KeyExpireAsync(PrefixKey(key), expireAt);

    /// <inheritdoc />
    public async Task<bool> KeyPersistAsync(string key) =>
        await _db.KeyPersistAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<TimeSpan?> KeyTimeToLiveAsync(string key) =>
        await _db.KeyTimeToLiveAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<RedisType> KeyTypeAsync(string key) =>
        await _db.KeyTypeAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<bool> KeyRenameAsync(string oldKey, string newKey) =>
        await _db.KeyRenameAsync(PrefixKey(oldKey), PrefixKey(newKey));

    /// <inheritdoc />
    public async Task<string?> KeyRandomAsync()
    {
        var result = await _db.ExecuteAsync("RANDOMKEY");
        return result.IsNull ? null : StripKeyPrefix(result.ToString());
    }

    /// <inheritdoc />
    public async Task<byte[]?> KeyDumpAsync(string key) =>
        await _db.KeyDumpAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task KeyRestoreAsync(string key, byte[] value, TimeSpan? expiry = null) =>
        await _db.KeyRestoreAsync(PrefixKey(key), value, expiry);

    /// <inheritdoc />
    public async Task<bool> KeyCopyAsync(string sourceKey, string destinationKey, bool replace = false) =>
        await _db.KeyCopyAsync(PrefixKey(sourceKey), PrefixKey(destinationKey), replace: replace);

    /// <inheritdoc />
    public async Task<TimeSpan?> KeyIdleTimeAsync(string key) =>
        await _db.KeyIdleTimeAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<long> KeyTouchAsync(params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        return await _db.KeyTouchAsync(redisKeys);
    }

    /// <inheritdoc />
    public async Task<long> KeyUnlinkAsync(params string[] keys)
    {
        var args = keys.Select(k => (object)PrefixKey(k)).ToArray();
        var result = await _db.ExecuteAsync("UNLINK", args);
        return (long)result;
    }

    // ==================== String 操作 ====================

    /// <inheritdoc />
    public async Task SetAsync<T>(string key, T value, TimeSpan? expiry = null)
    {
        var json = JsonSerializer.Serialize(value, _jsonOptions);
        await _db.StringSetAsync(PrefixKey(key), json, expiry, When.Always);
    }

    /// <inheritdoc />
    public async Task<T?> GetAsync<T>(string key)
    {
        var value = await _db.StringGetAsync(PrefixKey(key));
        if (!value.HasValue)
            return default;

        return JsonSerializer.Deserialize<T>(value.ToString(), _jsonOptions);
    }

    /// <inheritdoc />
    public async Task SetStringAsync(string key, string value, TimeSpan? expiry = null) =>
        await _db.StringSetAsync(PrefixKey(key), value, expiry, When.Always);

    /// <inheritdoc />
    public async Task<string?> GetStringAsync(string key)
    {
        var value = await _db.StringGetAsync(PrefixKey(key));
        return value.HasValue ? value.ToString() : null;
    }

    /// <inheritdoc />
    public async Task<bool> SetIfNotExistsAsync<T>(string key, T value, TimeSpan? expiry = null)
    {
        var json = JsonSerializer.Serialize(value, _jsonOptions);
        return await _db.StringSetAsync(PrefixKey(key), json, expiry, When.NotExists);
    }

    /// <inheritdoc />
    public async Task<T?> GetSetAsync<T>(string key, T newValue)
    {
        var json = JsonSerializer.Serialize(newValue, _jsonOptions);
        var oldValue = await _db.StringGetSetAsync(PrefixKey(key), json);
        if (!oldValue.HasValue)
            return default;

        return JsonSerializer.Deserialize<T>(oldValue.ToString(), _jsonOptions);
    }

    /// <inheritdoc />
    public async Task<long> StringAppendAsync(string key, string value) =>
        await _db.StringAppendAsync(PrefixKey(key), value);

    /// <inheritdoc />
    public async Task<string?> StringGetRangeAsync(string key, long start, long end)
    {
        var value = await _db.StringGetRangeAsync(PrefixKey(key), start, end);
        return value.HasValue ? value.ToString() : null;
    }

    /// <inheritdoc />
    public async Task<long> StringLengthAsync(string key) =>
        await _db.StringLengthAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task SetMultipleAsync(KeyValuePair<string, string>[] pairs)
    {
        var entries = pairs.Select(p =>
            new KeyValuePair<RedisKey, RedisValue>(PrefixKey(p.Key), p.Value)).ToArray();
        await _db.StringSetAsync(entries);
    }

    /// <inheritdoc />
    public async Task<string?[]> GetMultipleAsync(params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        var values = await _db.StringGetAsync(redisKeys);
        return values.Select(v => v.HasValue ? v.ToString() : null).ToArray();
    }

    /// <inheritdoc />
    public async Task<long> IncrementAsync(string key, long value = 1) =>
        await _db.StringIncrementAsync(PrefixKey(key), value);

    /// <inheritdoc />
    public async Task<long> DecrementAsync(string key, long value = 1) =>
        await _db.StringDecrementAsync(PrefixKey(key), value);

    /// <inheritdoc />
    public async Task<double> IncrementAsync(string key, double value) =>
        await _db.StringIncrementAsync(PrefixKey(key), value);

    /// <inheritdoc />
    public async Task<RedisValueWithExpiry> StringGetWithExpiryAsync(string key) =>
        await _db.StringGetWithExpiryAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<string?> StringGetDeleteAsync(string key)
    {
        var value = await _db.StringGetDeleteAsync(PrefixKey(key));
        return value.HasValue ? value.ToString() : null;
    }

    /// <inheritdoc />
    public async Task<long> StringSetRangeAsync(string key, long offset, string value) =>
        (long)await _db.StringSetRangeAsync(PrefixKey(key), offset, value);

    // ==================== Bitmap（位图）操作 ====================

    /// <inheritdoc />
    public async Task<bool> StringSetBitAsync(string key, long offset, bool bit) =>
        await _db.StringSetBitAsync(PrefixKey(key), offset, bit);

    /// <inheritdoc />
    public async Task<bool> StringGetBitAsync(string key, long offset) =>
        await _db.StringGetBitAsync(PrefixKey(key), offset);

    /// <inheritdoc />
    public async Task<long> StringBitCountAsync(string key, long start = 0, long end = -1) =>
        await _db.StringBitCountAsync(PrefixKey(key), start, end);

    /// <inheritdoc />
    public async Task<long> StringBitOperationAsync(Bitwise operation, string destinationKey, params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        return await _db.StringBitOperationAsync(operation, PrefixKey(destinationKey), redisKeys);
    }

    /// <inheritdoc />
    public async Task<long> StringBitPositionAsync(string key, bool bit, long start = 0, long end = -1) =>
        await _db.StringBitPositionAsync(PrefixKey(key), bit, start, end);

    // ==================== Hash 操作 ====================

    /// <inheritdoc />
    public async Task HashSetAsync(string key, HashEntry[] hashEntries) =>
        await _db.HashSetAsync(PrefixKey(key), hashEntries);

    /// <inheritdoc />
    public async Task HashSetAsync<T>(string key, T entity) where T : class
    {
        var hashEntries = new List<HashEntry>();
        var properties = typeof(T).GetProperties();
        foreach (var prop in properties)
        {
            var valueObj = prop.GetValue(entity);

            hashEntries.Add(new HashEntry(prop.Name, ToHashRedisValue(valueObj, prop.PropertyType)));
        }
        await _db.HashSetAsync(PrefixKey(key), hashEntries.ToArray());
    }

    /// <inheritdoc />
    public async Task<T?> HashGetAsync<T>(string key) where T : new()
    {
        var prefixedKey = PrefixKey(key);
        var hashEntries = await _db.HashGetAllAsync(prefixedKey);
        if (hashEntries.Length == 0)
            return default;

        var result = new T();
        var type = typeof(T);
        foreach (var entry in hashEntries)
        {
            var prop = type.GetProperty(entry.Name!);
            if (prop != null)
            {
                prop.SetValue(result, ConvertRedisValue(entry.Value, prop.PropertyType));
            }
        }
        return result;
    }

    /// <inheritdoc />
    public async Task<HashEntry[]> HashGetAllAsync(string key) =>
        await _db.HashGetAllAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<string[]> HashKeysAsync(string key)
    {
        var values = await _db.HashKeysAsync(PrefixKey(key));
        return values.Select(v => v.ToString()).ToArray();
    }

    /// <inheritdoc />
    public async Task<RedisValue[]> HashValuesAsync(string key) =>
        await _db.HashValuesAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<long> HashLengthAsync(string key) =>
        await _db.HashLengthAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<TField?> HashGetFieldAsync<T, TField>(string key, Expression<Func<T, TField>> fieldExpression)
    {
        var fieldName = GetMemberName(fieldExpression);
        var redisValue = await _db.HashGetAsync(PrefixKey(key), fieldName);
        if (redisValue.IsNull)
            return default;

        return ConvertField<TField>(redisValue);
    }

    /// <inheritdoc />
    public async Task<TField?[]> HashGetFieldsAsync<T, TField>(string key, params Expression<Func<T, TField>>[] fieldExpressions)
    {
        if (fieldExpressions == null || fieldExpressions.Length == 0)
            throw new ArgumentException("至少需要一个字段表达式", nameof(fieldExpressions));

        var fieldNames = fieldExpressions.Select(GetMemberName).ToArray();
        var redisValues = await _db.HashGetAsync(PrefixKey(key), fieldNames.Select(f => (RedisValue)f).ToArray());

        var result = new TField?[fieldNames.Length];
        for (var i = 0; i < fieldNames.Length; i++)
        {
            result[i] = redisValues[i].IsNull ? default : ConvertField<TField>(redisValues[i]);
        }
        return result;
    }

    /// <inheritdoc />
    public async Task HashSetFieldAsync<T, TField>(string key, Expression<Func<T, TField>> fieldExpression, TField value)
    {
        var fieldName = GetMemberName(fieldExpression);
        await _db.HashSetAsync(PrefixKey(key), fieldName, ToHashRedisValue(value, typeof(TField)));
    }

    /// <inheritdoc />
    public async Task<double> HashIncrementAsync(string key, string field, double value = 1) =>
        await _db.HashIncrementAsync(PrefixKey(key), field, value);

    /// <inheritdoc />
    public async Task<TField> HashIncrementAsync<T, TField>(string key, Expression<Func<T, TField>> fieldExpression, double value)
    {
        var fieldName = GetMemberName(fieldExpression);
        var prefixedKey = PrefixKey(key);
        var result = await _db.HashIncrementAsync(prefixedKey, fieldName, value);
        return (TField)Convert.ChangeType(result, typeof(TField));
    }

    /// <inheritdoc />
    public async Task<TField> HashDecrementAsync<T, TField>(string key, Expression<Func<T, TField>> fieldExpression, double value)
    {
        var fieldName = GetMemberName(fieldExpression);
        var prefixedKey = PrefixKey(key);
        var result = await _db.HashDecrementAsync(prefixedKey, fieldName, value);
        return (TField)Convert.ChangeType(result, typeof(TField));
    }

    /// <inheritdoc />
    public async Task HashIncrementBatchAsync<T, TField>(
        Expression<Func<T, TField>> fieldExpression, string keyPrefix, Dictionary<int, int> increments)
    {
        if (increments == null || increments.Count == 0)
            return;

        var fieldName = GetMemberName(fieldExpression);
        var tasks = new List<Task>();
        foreach (var item in increments)
        {
            tasks.Add(_db.HashIncrementAsync(PrefixKey($"{keyPrefix}{item.Key}"), fieldName, item.Value));
        }
        await Task.WhenAll(tasks);
    }

    /// <inheritdoc />
    public async Task<bool> HashDeleteFieldAsync(string key, string field) =>
        await _db.HashDeleteAsync(PrefixKey(key), field);

    /// <inheritdoc />
    public async Task<long> HashDeleteFieldsAsync(string key, params string[] fields)
    {
        var redisFields = fields.Select(f => (RedisValue)f).ToArray();
        return await _db.HashDeleteAsync(PrefixKey(key), redisFields);
    }

    /// <inheritdoc />
    public async Task<bool> HashFieldExistsAsync(string key, string field) =>
        await _db.HashExistsAsync(PrefixKey(key), field);

    /// <inheritdoc />
    public IAsyncEnumerable<HashEntry> HashScanAsync(string key, string pattern = "*", int pageSize = 250)
        => HashScanAsyncCore(key, pattern, pageSize);

    private async IAsyncEnumerable<HashEntry> HashScanAsyncCore(
        string key, string pattern, int pageSize,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await foreach (var entry in _db.HashScanAsync(PrefixKey(key), pattern, pageSize).WithCancellation(cancellationToken))
        {
            yield return entry;
        }
    }

    // ==================== Hash 批量操作（Pipeline） ====================

    /// <inheritdoc />
    public async Task<TField?[]> HashGetFieldBatchAsync<T, TField>(IList<string> keys, Expression<Func<T, TField>> fieldExpression)
    {
        if (keys == null || keys.Count == 0)
            return [];

        var fieldName = (RedisValue)GetMemberName(fieldExpression);

        var batch = _db.CreateBatch();
        var tasks = new Task<RedisValue>[keys.Count];
        for (var i = 0; i < keys.Count; i++)
        {
            tasks[i] = batch.HashGetAsync(PrefixKey(keys[i]), fieldName);
        }
        batch.Execute();
        await Task.WhenAll(tasks);

        var result = new TField?[keys.Count];
        for (var i = 0; i < keys.Count; i++)
        {
            var redisValue = tasks[i].Result;
            result[i] = redisValue.IsNull ? default : ConvertField<TField>(redisValue);
        }
        return result;
    }

    /// <inheritdoc />
    public async Task<T?[]> HashGetBatchAsync<T>(IList<string> keys) where T : new()
    {
        if (keys == null || keys.Count == 0)
            return [];

        var batch = _db.CreateBatch();
        var tasks = new Task<HashEntry[]>[keys.Count];
        for (var i = 0; i < keys.Count; i++)
        {
            tasks[i] = batch.HashGetAllAsync(PrefixKey(keys[i]));
        }
        batch.Execute();
        await Task.WhenAll(tasks);

        var type = typeof(T);
        var result = new T?[keys.Count];
        for (var i = 0; i < keys.Count; i++)
        {
            var hashEntries = tasks[i].Result;
            if (hashEntries == null || hashEntries.Length == 0)
            {
                result[i] = default;
                continue;
            }
            var obj = new T();
            foreach (var entry in hashEntries)
            {
                var prop = type.GetProperty(entry.Name!);
                if (prop != null)
                {
                    prop.SetValue(obj, ConvertRedisValue(entry.Value, prop.PropertyType));
                }
            }
            result[i] = obj;
        }
        return result;
    }

    // ==================== List 操作 ====================

    /// <inheritdoc />
    public async Task<long> ListLeftPushAsync<T>(string key, T value) =>
        await _db.ListLeftPushAsync(PrefixKey(key), ToRedisValue(value));

    /// <inheritdoc />
    public async Task<long> ListRightPushAsync<T>(string key, T value) =>
        await _db.ListRightPushAsync(PrefixKey(key), ToRedisValue(value));

    /// <inheritdoc />
    public async Task<long> ListLeftPushAsync<T>(string key, IEnumerable<T> values)
    {
        var redisValues = values.Select(ToRedisValue).ToArray();
        return await _db.ListLeftPushAsync(PrefixKey(key), redisValues);
    }

    /// <inheritdoc />
    public async Task<long> ListRightPushAsync<T>(string key, IEnumerable<T> values)
    {
        var redisValues = values.Select(ToRedisValue).ToArray();
        return await _db.ListRightPushAsync(PrefixKey(key), redisValues);
    }

    /// <inheritdoc />
    public async Task<T?> ListLeftPopAsync<T>(string key) =>
        FromRedisValue<T>(await _db.ListLeftPopAsync(PrefixKey(key)));

    /// <inheritdoc />
    public async Task<T?> ListRightPopAsync<T>(string key) =>
        FromRedisValue<T>(await _db.ListRightPopAsync(PrefixKey(key)));

    /// <inheritdoc />
    public async Task<T[]> ListRangeAsync<T>(string key, long start = 0, long stop = -1)
    {
        var values = await _db.ListRangeAsync(PrefixKey(key), start, stop);
        return values.Select(v => FromRedisValue<T>(v)!).ToArray();
    }

    /// <inheritdoc />
    public async Task<long> ListLengthAsync(string key) =>
        await _db.ListLengthAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<T?> ListGetByIndexAsync<T>(string key, long index) =>
        FromRedisValue<T>(await _db.ListGetByIndexAsync(PrefixKey(key), index));

    /// <inheritdoc />
    public async Task ListSetByIndexAsync<T>(string key, long index, T value) =>
        await _db.ListSetByIndexAsync(PrefixKey(key), index, ToRedisValue(value));

    /// <inheritdoc />
    public async Task<long> ListInsertAsync<T>(string key, T pivot, T value, bool insertBefore = true) =>
        insertBefore
            ? await _db.ListInsertBeforeAsync(PrefixKey(key), ToRedisValue(pivot), ToRedisValue(value))
            : await _db.ListInsertAfterAsync(PrefixKey(key), ToRedisValue(pivot), ToRedisValue(value));

    /// <inheritdoc />
    public async Task<long> ListRemoveAsync<T>(string key, T value, long count = 0) =>
        await _db.ListRemoveAsync(PrefixKey(key), ToRedisValue(value), count);

    /// <inheritdoc />
    public async Task ListTrimAsync(string key, long start, long stop) =>
        await _db.ListTrimAsync(PrefixKey(key), start, stop);

    /// <inheritdoc />
    public async Task<T?> ListMoveAsync<T>(string sourceKey, string destinationKey) =>
        FromRedisValue<T>(await _db.ListMoveAsync(
            PrefixKey(sourceKey), PrefixKey(destinationKey),
            ListSide.Right, ListSide.Left));

    /// <inheritdoc />
    public async Task<long?> ListPositionAsync<T>(string key, T value, long rank = 1, long maxLength = 0)
    {
        var position = await _db.ListPositionAsync(PrefixKey(key), ToRedisValue(value), rank, maxLength);
        return position >= 0 ? position : null;
    }

    // ==================== Set 操作 ====================

    /// <inheritdoc />
    public async Task<bool> SetAddAsync<T>(string key, T value) =>
        await _db.SetAddAsync(PrefixKey(key), ToRedisValue(value));

    /// <inheritdoc />
    public async Task<long> SetAddAsync<T>(string key, IEnumerable<T> values)
    {
        var redisValues = values.Select(ToRedisValue).ToArray();
        return await _db.SetAddAsync(PrefixKey(key), redisValues);
    }

    /// <inheritdoc />
    public async Task<bool> SetRemoveAsync<T>(string key, T value) =>
        await _db.SetRemoveAsync(PrefixKey(key), ToRedisValue(value));

    /// <inheritdoc />
    public async Task<long> SetRemoveAsync<T>(string key, IEnumerable<T> values)
    {
        var redisValues = values.Select(ToRedisValue).ToArray();
        return await _db.SetRemoveAsync(PrefixKey(key), redisValues);
    }

    /// <inheritdoc />
    public async Task<T[]> SetMembersAsync<T>(string key)
    {
        var values = await _db.SetMembersAsync(PrefixKey(key));
        return values.Select(v => FromRedisValue<T>(v)!).ToArray();
    }

    /// <inheritdoc />
    public async Task<bool> SetContainsAsync<T>(string key, T value) =>
        await _db.SetContainsAsync(PrefixKey(key), ToRedisValue(value));

    /// <inheritdoc />
    public async Task<long> SetLengthAsync(string key) =>
        await _db.SetLengthAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<T?> SetPopAsync<T>(string key) =>
        FromRedisValue<T>(await _db.SetPopAsync(PrefixKey(key)));

    /// <inheritdoc />
    public async Task<T[]> SetPopAsync<T>(string key, long count)
    {
        var values = await _db.SetPopAsync(PrefixKey(key), count);
        return values.Select(v => FromRedisValue<T>(v)!).ToArray();
    }

    /// <inheritdoc />
    public async Task<T?> SetRandomMemberAsync<T>(string key) =>
        FromRedisValue<T>(await _db.SetRandomMemberAsync(PrefixKey(key)));

    /// <inheritdoc />
    public async Task<T[]> SetRandomMembersAsync<T>(string key, long count)
    {
        var values = await _db.SetRandomMembersAsync(PrefixKey(key), count);
        return values.Select(v => FromRedisValue<T>(v)!).ToArray();
    }

    /// <inheritdoc />
    public async Task<T[]> SetUnionAsync<T>(params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        var values = await _db.SetCombineAsync(SetOperation.Union, redisKeys);
        return values.Select(v => FromRedisValue<T>(v)!).ToArray();
    }

    /// <inheritdoc />
    public async Task<T[]> SetIntersectAsync<T>(params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        var values = await _db.SetCombineAsync(SetOperation.Intersect, redisKeys);
        return values.Select(v => FromRedisValue<T>(v)!).ToArray();
    }

    /// <inheritdoc />
    public async Task<T[]> SetDifferenceAsync<T>(params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        var values = await _db.SetCombineAsync(SetOperation.Difference, redisKeys);
        return values.Select(v => FromRedisValue<T>(v)!).ToArray();
    }

    /// <inheritdoc />
    public async Task<long> SetUnionStoreAsync(string destination, params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        return await _db.SetCombineAndStoreAsync(SetOperation.Union, PrefixKey(destination), redisKeys);
    }

    /// <inheritdoc />
    public async Task<long> SetIntersectStoreAsync(string destination, params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        return await _db.SetCombineAndStoreAsync(SetOperation.Intersect, PrefixKey(destination), redisKeys);
    }

    /// <inheritdoc />
    public async Task<long> SetDifferenceStoreAsync(string destination, params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        return await _db.SetCombineAndStoreAsync(SetOperation.Difference, PrefixKey(destination), redisKeys);
    }

    /// <inheritdoc />
    public async Task<bool> SetMoveAsync<T>(string sourceKey, string destinationKey, T value) =>
        await _db.SetMoveAsync(PrefixKey(sourceKey), PrefixKey(destinationKey), ToRedisValue(value));

    /// <inheritdoc />
    public IAsyncEnumerable<T> SetScanAsync<T>(string key, string pattern = "*", int pageSize = 250)
        => SetScanAsyncCore<T>(key, pattern, pageSize);

    private async IAsyncEnumerable<T> SetScanAsyncCore<T>(
        string key, string pattern, int pageSize,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await foreach (var value in _db.SetScanAsync(PrefixKey(key), pattern, pageSize).WithCancellation(cancellationToken))
        {
            yield return FromRedisValue<T>(value)!;
        }
    }

    // ==================== Sorted Set 操作 ====================

    /// <inheritdoc />
    public async Task<bool> SortedSetAddAsync<T>(string key, T value, double score) =>
        await _db.SortedSetAddAsync(PrefixKey(key), ToRedisValue(value), score);

    /// <inheritdoc />
    public async Task<long> SortedSetAddAsync(string key, SortedSetEntry[] entries) =>
        await _db.SortedSetAddAsync(PrefixKey(key), entries);

    /// <inheritdoc />
    public async Task<bool> SortedSetRemoveAsync<T>(string key, T value) =>
        await _db.SortedSetRemoveAsync(PrefixKey(key), ToRedisValue(value));

    /// <inheritdoc />
    public async Task<long> SortedSetRemoveAsync<T>(string key, IEnumerable<T> values)
    {
        var redisValues = values.Select(ToRedisValue).ToArray();
        return await _db.SortedSetRemoveAsync(PrefixKey(key), redisValues);
    }

    /// <inheritdoc />
    public async Task<double?> SortedSetScoreAsync<T>(string key, T value) =>
        await _db.SortedSetScoreAsync(PrefixKey(key), ToRedisValue(value));

    /// <inheritdoc />
    public async Task<long?> SortedSetRankAsync<T>(string key, T value, Order order = Order.Ascending) =>
        await _db.SortedSetRankAsync(PrefixKey(key), ToRedisValue(value), order);

    /// <inheritdoc />
    public async Task<double> SortedSetIncrementAsync<T>(string key, T value, double increment) =>
        await _db.SortedSetIncrementAsync(PrefixKey(key), ToRedisValue(value), increment);

    /// <inheritdoc />
    public async Task<double> SortedSetDecrementAsync<T>(string key, T value, double decrement) =>
        await _db.SortedSetDecrementAsync(PrefixKey(key), ToRedisValue(value), decrement);

    /// <inheritdoc />
    public async Task<long> SortedSetLengthAsync(string key) =>
        await _db.SortedSetLengthAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<long> SortedSetCountAsync(string key, double min = double.NegativeInfinity, double max = double.PositiveInfinity) =>
        await _db.SortedSetLengthAsync(PrefixKey(key), min, max);

    /// <inheritdoc />
    public async Task<T[]> SortedSetRangeByRankAsync<T>(string key, long start = 0, long stop = -1, Order order = Order.Ascending)
    {
        var values = await _db.SortedSetRangeByRankAsync(PrefixKey(key), start, stop, order);
        return values.Select(v => FromRedisValue<T>(v)!).ToArray();
    }

    /// <inheritdoc />
    public async Task<SortedSetEntry[]> SortedSetRangeByRankWithScoresAsync(string key, long start = 0, long stop = -1, Order order = Order.Ascending) =>
        await _db.SortedSetRangeByRankWithScoresAsync(PrefixKey(key), start, stop, order);

    /// <inheritdoc />
    public async Task<T[]> SortedSetRangeByScoreAsync<T>(string key, double min = double.NegativeInfinity, double max = double.PositiveInfinity, Order order = Order.Ascending, long skip = 0, long take = -1)
    {
        var values = await _db.SortedSetRangeByScoreAsync(PrefixKey(key), min, max, Exclude.None, order, skip, take);
        return values.Select(v => FromRedisValue<T>(v)!).ToArray();
    }

    /// <inheritdoc />
    public async Task<SortedSetEntry[]> SortedSetRangeByScoreWithScoresAsync(string key, double min = double.NegativeInfinity, double max = double.PositiveInfinity, Order order = Order.Ascending, long skip = 0, long take = -1) =>
        await _db.SortedSetRangeByScoreWithScoresAsync(PrefixKey(key), min, max, Exclude.None, order, skip, take);

    /// <inheritdoc />
    public async Task<long> SortedSetRemoveRangeByScoreAsync(string key, double min, double max) =>
        await _db.SortedSetRemoveRangeByScoreAsync(PrefixKey(key), min, max);

    /// <inheritdoc />
    public async Task<long> SortedSetRemoveRangeByRankAsync(string key, long start, long stop) =>
        await _db.SortedSetRemoveRangeByRankAsync(PrefixKey(key), start, stop);

    /// <inheritdoc />
    public async Task<SortedSetEntry?> SortedSetPopMinAsync(string key)
    {
        var entries = await _db.SortedSetPopAsync(PrefixKey(key), count: 1, Order.Ascending);
        return entries.Length > 0 ? entries[0] : null;
    }

    /// <inheritdoc />
    public async Task<SortedSetEntry?> SortedSetPopMaxAsync(string key)
    {
        var entries = await _db.SortedSetPopAsync(PrefixKey(key), count: 1, Order.Descending);
        return entries.Length > 0 ? entries[0] : null;
    }

    /// <inheritdoc />
    public async Task<long> SortedSetUnionStoreAsync(string destination, params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        return await _db.SortedSetCombineAndStoreAsync(SetOperation.Union, PrefixKey(destination), redisKeys);
    }

    /// <inheritdoc />
    public async Task<long> SortedSetIntersectStoreAsync(string destination, params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        return await _db.SortedSetCombineAndStoreAsync(SetOperation.Intersect, PrefixKey(destination), redisKeys);
    }

    /// <inheritdoc />
    public async Task<RedisValue[]> SortedSetRangeByValueAsync(string key, RedisValue min = default, RedisValue max = default, Exclude exclude = Exclude.None, long skip = 0, long take = -1) =>
        await _db.SortedSetRangeByValueAsync(PrefixKey(key), min, max, exclude, skip, take);

    /// <inheritdoc />
    public async Task<long> SortedSetLengthByValueAsync(string key, RedisValue min, RedisValue max, Exclude exclude = Exclude.None) =>
        await _db.SortedSetLengthByValueAsync(PrefixKey(key), min, max, exclude);

    /// <inheritdoc />
    public async Task<long> SortedSetRemoveRangeByValueAsync(string key, RedisValue min, RedisValue max, Exclude exclude = Exclude.None) =>
        await _db.SortedSetRemoveRangeByValueAsync(PrefixKey(key), min, max, exclude);

    /// <inheritdoc />
    public async Task<double?[]> SortedSetScoresAsync(string key, params RedisValue[] members) =>
        await _db.SortedSetScoresAsync(PrefixKey(key), members);

    /// <inheritdoc />
    public IAsyncEnumerable<SortedSetEntry> SortedSetScanAsync(string key, string pattern = "*", int pageSize = 250)
        => SortedSetScanAsyncCore(key, pattern, pageSize);

    private async IAsyncEnumerable<SortedSetEntry> SortedSetScanAsyncCore(
        string key, string pattern, int pageSize,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await foreach (var entry in _db.SortedSetScanAsync(PrefixKey(key), pattern, pageSize).WithCancellation(cancellationToken))
        {
            yield return entry;
        }
    }

    // ==================== HyperLogLog 操作 ====================

    /// <inheritdoc />
    public async Task<bool> HyperLogLogAddAsync(string key, string value) =>
        await _db.HyperLogLogAddAsync(PrefixKey(key), value);

    /// <inheritdoc />
    public async Task<bool> HyperLogLogAddAsync(string key, string[] values)
    {
        var redisValues = values.Select(v => (RedisValue)v).ToArray();
        return await _db.HyperLogLogAddAsync(PrefixKey(key), redisValues);
    }

    /// <inheritdoc />
    public async Task<long> HyperLogLogCountAsync(params string[] keys)
    {
        var redisKeys = keys.Select(k => PrefixRedisKey(k)).ToArray();
        return await _db.HyperLogLogLengthAsync(redisKeys);
    }

    /// <inheritdoc />
    public async Task HyperLogLogMergeAsync(string destination, params string[] sourceKeys)
    {
        var redisKeys = sourceKeys.Select(k => PrefixRedisKey(k)).ToArray();
        await _db.HyperLogLogMergeAsync(PrefixKey(destination), redisKeys);
    }

    // ==================== Geo 地理位置操作 ====================

    /// <inheritdoc />
    public async Task<bool> GeoAddAsync(string key, double longitude, double latitude, string member) =>
        await _db.GeoAddAsync(PrefixKey(key), longitude, latitude, member);

    /// <inheritdoc />
    public async Task<long> GeoAddAsync(string key, GeoEntry[] entries) =>
        await _db.GeoAddAsync(PrefixKey(key), entries);

    /// <inheritdoc />
    public async Task<GeoPosition?> GeoPositionAsync(string key, string member) =>
        await _db.GeoPositionAsync(PrefixKey(key), member);

    /// <inheritdoc />
    public async Task<double?> GeoDistanceAsync(string key, string member1, string member2, GeoUnit unit = GeoUnit.Meters) =>
        await _db.GeoDistanceAsync(PrefixKey(key), member1, member2, unit);

    /// <inheritdoc />
    public async Task<string?> GeoHashAsync(string key, string member) =>
        await _db.GeoHashAsync(PrefixKey(key), member);

    /// <inheritdoc />
    public async Task<GeoRadiusResult[]> GeoSearchAsync(string key, string member, double radius, GeoUnit unit = GeoUnit.Meters, int count = -1, Order? order = null) =>
        await _db.GeoRadiusAsync(PrefixKey(key), member, radius, unit, count, order);

    /// <inheritdoc />
    public async Task<GeoRadiusResult[]> GeoSearchAsync(string key, double longitude, double latitude, double radius, GeoUnit unit = GeoUnit.Meters, int count = -1, Order? order = null) =>
        await _db.GeoRadiusAsync(PrefixKey(key), longitude, latitude, radius, unit, count, order);

    /// <inheritdoc />
    public async Task<bool> GeoRemoveAsync(string key, string member) =>
        await _db.GeoRemoveAsync(PrefixKey(key), member);

    /// <inheritdoc />
    public async Task<GeoPosition?[]> GeoPositionsAsync(string key, params string[] members)
    {
        var redisMembers = members.Select(m => (RedisValue)m).ToArray();
        return await _db.GeoPositionAsync(PrefixKey(key), redisMembers);
    }

    /// <inheritdoc />
    public async Task<string?[]> GeoHashesAsync(string key, params string[] members)
    {
        var redisMembers = members.Select(m => (RedisValue)m).ToArray();
        return await _db.GeoHashAsync(PrefixKey(key), redisMembers);
    }

    // ==================== Stream 操作 ====================

    /// <inheritdoc />
    public async Task<string?> StreamAddAsync(string key, NameValueEntry[] fields, string? messageId = null, int? maxLength = null) =>
        await _db.StreamAddAsync(PrefixKey(key), fields, messageId, maxLength);

    /// <inheritdoc />
    public async Task<string?> StreamAddAsync(string key, string field, string value, string? messageId = null, int? maxLength = null) =>
        await _db.StreamAddAsync(PrefixKey(key), field, value, messageId, maxLength);

    /// <inheritdoc />
    public async Task<long> StreamLengthAsync(string key) =>
        await _db.StreamLengthAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<StreamEntry[]> StreamRangeAsync(string key, string? minId = null, string? maxId = null, int? count = null) =>
        await _db.StreamRangeAsync(PrefixKey(key), minId, maxId, count);

    /// <inheritdoc />
    public async Task<StreamEntry[]> StreamReverseRangeAsync(string key, string? maxId = null, string? minId = null, int? count = null) =>
        await _db.StreamRangeAsync(PrefixKey(key), maxId ?? "+", minId ?? "-", count, messageOrder: Order.Descending);

    /// <inheritdoc />
    public async Task<StreamEntry[]> StreamReadAsync(string key, string position = "0-0", int? count = null) =>
        await _db.StreamReadAsync(PrefixKey(key), position, count);

    /// <inheritdoc />
    public async Task<long> StreamDeleteAsync(string key, params string[] messageIds)
    {
        var redisIds = messageIds.Select(id => (RedisValue)id).ToArray();
        return await _db.StreamDeleteAsync(PrefixKey(key), redisIds);
    }

    /// <inheritdoc />
    public async Task<long> StreamTrimAsync(string key, int maxLength) =>
        await _db.StreamTrimAsync(PrefixKey(key), maxLength);

    /// <inheritdoc />
    public async Task<StreamInfo> StreamInfoAsync(string key) =>
        await _db.StreamInfoAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<bool> StreamCreateConsumerGroupAsync(string key, string groupName, string? position = null) =>
        await _db.StreamCreateConsumerGroupAsync(PrefixKey(key), groupName, position);

    /// <inheritdoc />
    public async Task<StreamEntry[]> StreamReadGroupAsync(string key, string groupName, string consumerName, string? position = null, int? count = null) =>
        await _db.StreamReadGroupAsync(PrefixKey(key), groupName, consumerName, position, count);

    /// <inheritdoc />
    public async Task<long> StreamAcknowledgeAsync(string key, string groupName, params string[] messageIds)
    {
        var redisIds = messageIds.Select(id => (RedisValue)id).ToArray();
        return await _db.StreamAcknowledgeAsync(PrefixKey(key), groupName, redisIds);
    }

    /// <inheritdoc />
    public async Task<StreamPendingInfo> StreamPendingAsync(string key, string groupName) =>
        await _db.StreamPendingAsync(PrefixKey(key), groupName);

    /// <inheritdoc />
    public async Task<StreamEntry[]> StreamClaimAsync(string key, string groupName, string consumerName, long minIdleTimeMs, params string[] messageIds)
    {
        var redisIds = messageIds.Select(id => (RedisValue)id).ToArray();
        return await _db.StreamClaimAsync(PrefixKey(key), groupName, consumerName, minIdleTimeMs, redisIds);
    }

    /// <inheritdoc />
    public async Task<StreamConsumerInfo[]> StreamConsumerInfoAsync(string key, string groupName) =>
        await _db.StreamConsumerInfoAsync(PrefixKey(key), groupName);

    /// <inheritdoc />
    public async Task<StreamGroupInfo[]> StreamGroupInfoAsync(string key) =>
        await _db.StreamGroupInfoAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<long> StreamDeleteConsumerAsync(string key, string groupName, string consumerName) =>
        await _db.StreamDeleteConsumerAsync(PrefixKey(key), groupName, consumerName);

    /// <inheritdoc />
    public async Task<bool> StreamDeleteConsumerGroupAsync(string key, string groupName)
    {
        var result = await _db.ExecuteAsync("XGROUP", "DESTROY", (string)PrefixKey(key), groupName);
        return (long)result == 1;
    }

    // ==================== 单 Redis 实例分布式锁 ====================

    /// <summary>默认重试基础延迟</summary>
    private static readonly TimeSpan DefaultRetryDelay = TimeSpan.FromMilliseconds(200);

    /// <inheritdoc />
    public async Task<bool> LockAsync(string key, string value, TimeSpan expiry) =>
        await _db.StringSetAsync(PrefixKey(key), value, expiry, When.NotExists);

    /// <inheritdoc />
    public async Task<bool> LockReleaseAsync(string key, string value)
    {
        const string luaScript = """
            if redis.call('get', KEYS[1]) == ARGV[1] then
                return redis.call('del', KEYS[1])
            else
                return 0
            end
            """;

        var result = await _db.ScriptEvaluateAsync(
            luaScript,
            keys: [PrefixKey(key)],
            values: [value]);
        return (long)result == 1;
    }

    /// <inheritdoc />
    public async Task<bool> LockExtendAsync(string key, string value, TimeSpan expiry)
    {
        const string luaScript = """
            if redis.call('get', KEYS[1]) == ARGV[1] then
                return redis.call('pexpire', KEYS[1], ARGV[2])
            else
                return 0
            end
            """;

        var result = await _db.ScriptEvaluateAsync(
            luaScript,
            keys: [PrefixKey(key)],
            values: [value, (long)expiry.TotalMilliseconds]);
        return (long)result == 1;
    }

    /// <inheritdoc />
    public async Task<bool> LockWithRetryAsync(
        string key, string value, TimeSpan expiry,
        int retryCount = 3, TimeSpan? retryDelay = null,
        CancellationToken cancellationToken = default)
    {
        var baseDelay = retryDelay ?? DefaultRetryDelay;

        for (var i = 0; i <= retryCount; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (await LockAsync(key, value, expiry))
                return true;

            if (i < retryCount)
            {
                // 随机化退避延迟，避免多客户端惊群效应
                var jitter = TimeSpan.FromMilliseconds(
                    Random.Shared.Next(0, (int)baseDelay.TotalMilliseconds));
                await Task.Delay(baseDelay + jitter, cancellationToken);
            }
        }

        return false;
    }

    /// <inheritdoc />
    public async Task<string?> LockQueryAsync(string key)
    {
        var value = await _db.StringGetAsync(PrefixKey(key));
        return value.HasValue ? value.ToString() : null;
    }

    /// <inheritdoc />
    public async Task<TimeSpan?> LockTimeToLiveAsync(string key) =>
        await _db.KeyTimeToLiveAsync(PrefixKey(key));

    /// <inheritdoc />
    public async Task<IDistributedLock?> AcquireLockAsync(
        string key, TimeSpan expiry,
        TimeSpan? renewInterval = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var value = Guid.NewGuid().ToString("N");
        var acquired = await LockAsync(key, value, expiry);
        if (!acquired) return null;

        var interval = renewInterval ?? TimeSpan.FromMilliseconds(expiry.TotalMilliseconds / 3);
        return new DistributedLock(_db, key, PrefixKey(key), value, expiry, interval, _logger);
    }

    /// <inheritdoc />
    public async Task<IDistributedLock?> AcquireLockAsync(
        string key, TimeSpan expiry,
        int retryCount, TimeSpan? retryDelay = null,
        TimeSpan? renewInterval = null,
        CancellationToken cancellationToken = default)
    {
        var value = Guid.NewGuid().ToString("N");
        var acquired = await LockWithRetryAsync(key, value, expiry, retryCount, retryDelay, cancellationToken);
        if (!acquired) return null;

        var interval = renewInterval ?? TimeSpan.FromMilliseconds(expiry.TotalMilliseconds / 3);
        return new DistributedLock(_db, key, PrefixKey(key), value, expiry, interval, _logger);
    }

    /// <inheritdoc />
    public async Task ExecuteWithLockAsync(
        string key, TimeSpan expiry, Func<CancellationToken, Task> action,
        int retryCount = 3, TimeSpan? retryDelay = null,
        CancellationToken cancellationToken = default)
    {
        await using var lockHandle = await AcquireLockAsync(
            key, expiry, retryCount, retryDelay, cancellationToken: cancellationToken);

        if (lockHandle is null)
            throw new InvalidOperationException($"无法获取分布式锁: {key}");

        // 联合 CancellationToken：外部取消 或 锁丢失 均会取消操作
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken, lockHandle.LockLostToken);

        await action(linkedCts.Token);
    }

    /// <inheritdoc />
    public async Task<T> ExecuteWithLockAsync<T>(
        string key, TimeSpan expiry, Func<CancellationToken, Task<T>> func,
        int retryCount = 3, TimeSpan? retryDelay = null,
        CancellationToken cancellationToken = default)
    {
        await using var lockHandle = await AcquireLockAsync(
            key, expiry, retryCount, retryDelay, cancellationToken: cancellationToken);

        if (lockHandle is null)
            throw new InvalidOperationException($"无法获取分布式锁: {key}");

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken, lockHandle.LockLostToken);

        return await func(linkedCts.Token);
    }

    // ==================== 发布/订阅 ====================

    /// <inheritdoc />
    public async Task<long> PublishAsync(string channel, string message)
    {
        var subscriber = _connection.GetSubscriber();
        return await subscriber.PublishAsync(RedisChannel.Literal(channel), message);
    }

    /// <inheritdoc />
    public async Task<long> PublishAsync<T>(string channel, T message)
    {
        var json = JsonSerializer.Serialize(message, _jsonOptions);
        var subscriber = _connection.GetSubscriber();
        return await subscriber.PublishAsync(RedisChannel.Literal(channel), json);
    }

    /// <inheritdoc />
    public async Task SubscribeAsync(string channel, Action<RedisChannel, RedisValue> handler)
    {
        var subscriber = _connection.GetSubscriber();
        await subscriber.SubscribeAsync(RedisChannel.Literal(channel), handler);
    }

    /// <inheritdoc />
    public async Task SubscribePatternAsync(string pattern, Action<RedisChannel, RedisValue> handler)
    {
        var subscriber = _connection.GetSubscriber();
        await subscriber.SubscribeAsync(RedisChannel.Pattern(pattern), handler);
    }

    /// <inheritdoc />
    public async Task UnsubscribeAsync(string channel)
    {
        var subscriber = _connection.GetSubscriber();
        await subscriber.UnsubscribeAsync(RedisChannel.Literal(channel));
    }

    /// <inheritdoc />
    public async Task UnsubscribePatternAsync(string pattern)
    {
        var subscriber = _connection.GetSubscriber();
        await subscriber.UnsubscribeAsync(RedisChannel.Pattern(pattern));
    }

    // ==================== 事务操作 ====================

    /// <inheritdoc />
    public ITransaction CreateTransaction() => _db.CreateTransaction();

    /// <inheritdoc />
    public async Task<bool> ExecuteTransactionAsync(Func<ITransaction, Condition[]> conditions, Func<ITransaction, Task[]> operations)
    {
        var tran = _db.CreateTransaction();

        foreach (var condition in conditions(tran))
        {
            tran.AddCondition(condition);
        }

        var tasks = operations(tran);
        var committed = await tran.ExecuteAsync();

        if (committed)
        {
            await Task.WhenAll(tasks);
        }

        return committed;
    }

    // ==================== Lua 脚本 ====================

    /// <inheritdoc />
    public async Task<RedisResult> ScriptEvaluateAsync(string script, RedisKey[]? keys = null, RedisValue[]? values = null) =>
        await _db.ScriptEvaluateAsync(script, keys, values);

    /// <inheritdoc />
    public async Task<RedisResult> ScriptEvaluateAsync(byte[] scriptHash, RedisKey[]? keys = null, RedisValue[]? values = null) =>
        await _db.ScriptEvaluateAsync(scriptHash, keys, values);

    /// <inheritdoc />
    public async Task<byte[]> ScriptLoadAsync(string script)
    {
        var server = GetServer();
        return await server.ScriptLoadAsync(script);
    }

    // ==================== Pipeline 批量操作 ====================

    /// <inheritdoc />
    public async Task ExecuteBatchAsync(params Func<IBatch, Task>[] operations)
    {
        var batch = _db.CreateBatch();
        var tasks = new List<Task>();

        foreach (var operation in operations)
        {
            tasks.Add(operation(batch));
        }

        batch.Execute();
        await Task.WhenAll(tasks);
    }

    // ==================== 服务器操作 ====================

    /// <inheritdoc />
    public async Task<string> ServerInfoAsync(EndPoint? endpoint = null)
    {
        var server = GetServer(endpoint);
        var info = await server.InfoAsync();
        return string.Join(Environment.NewLine, info.SelectMany(g =>
            g.Select(p => $"{g.Key}.{p.Key}={p.Value}")));
    }

    /// <inheritdoc />
    public async Task<long> DatabaseSizeAsync(EndPoint? endpoint = null)
    {
        var server = GetServer(endpoint);
        return await server.DatabaseSizeAsync(_db.Database);
    }

    /// <inheritdoc />
    public async Task<DateTime> LastSaveAsync(EndPoint? endpoint = null)
    {
        var server = GetServer(endpoint);
        return await server.LastSaveAsync();
    }

    /// <inheritdoc />
    public async Task<DateTime> ServerTimeAsync(EndPoint? endpoint = null)
    {
        var server = GetServer(endpoint);
        return await server.TimeAsync();
    }

    /// <inheritdoc />
    public async Task FlushDatabaseAsync(EndPoint? endpoint = null)
    {
        var server = GetServer(endpoint);
        await server.FlushDatabaseAsync(_db.Database);
    }

    /// <inheritdoc />
    public async Task<RedisResult> SlowLogGetAsync(int count = 10, EndPoint? endpoint = null)
    {
        var server = GetServer(endpoint);
        return await _db.ExecuteAsync("SLOWLOG", "GET", count);
    }

    // ==================== 原始命令执行 ====================

    /// <inheritdoc />
    public async Task<RedisResult> ExecuteAsync(string command, params object[] args) =>
        await _db.ExecuteAsync(command, args);

    // ==================== 额外服务器操作 ====================

    /// <inheritdoc />
    public async Task<ClientInfo[]> ClientListAsync(EndPoint? endpoint = null)
    {
        var server = GetServer(endpoint);
        return await server.ClientListAsync();
    }

    /// <inheritdoc />
    public async Task<KeyValuePair<string, string>[]> ConfigGetAsync(string pattern = "*", EndPoint? endpoint = null)
    {
        var server = GetServer(endpoint);
        return await server.ConfigGetAsync(pattern);
    }

    /// <inheritdoc />
    public async Task ConfigSetAsync(string key, string value, EndPoint? endpoint = null)
    {
        var server = GetServer(endpoint);
        await server.ConfigSetAsync(key, value);
    }

    /// <inheritdoc />
    public async Task ScriptFlushAsync(EndPoint? endpoint = null)
    {
        var server = GetServer(endpoint);
        await server.ScriptFlushAsync();
    }

    // ==================== 私有方法 ====================

    private static string GetMemberName<T, TField>(Expression<Func<T, TField>> expression)
    {
        if (expression.Body is MemberExpression memberExpression)
            return memberExpression.Member.Name;

        throw new ArgumentException("表达式必须是字段访问表达式（如 x => x.PropertyName）", nameof(expression));
    }

    private static TField ConvertField<TField>(RedisValue redisValue)
    {
        return (TField?)ConvertRedisValue(redisValue, typeof(TField))!;
    }

    private static RedisValue ToHashRedisValue(object? value, Type targetType)
    {
        if (value is null) return RedisValue.EmptyString;

        var underlyingType = Nullable.GetUnderlyingType(targetType) ?? targetType;

        if (underlyingType.IsEnum)
            return Convert.ToInt64(value, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture);

        if (underlyingType == typeof(DateTime))
            return ((DateTime)value).ToString("O", CultureInfo.InvariantCulture);

        if (underlyingType == typeof(DateTimeOffset))
            return ((DateTimeOffset)value).ToString("O", CultureInfo.InvariantCulture);

        if (underlyingType == typeof(bool))
            return ((bool)value) ? "true" : "false";

        if (value is IFormattable formattable)
            return formattable.ToString(null, CultureInfo.InvariantCulture);

        return value.ToString() ?? string.Empty;
    }

    private static object? ConvertRedisValue(RedisValue value, Type targetType)
    {
        if (value.IsNull)
            return null;

        var underlyingType = Nullable.GetUnderlyingType(targetType) ?? targetType;
        var valueString = value.ToString();

        if (valueString.Length == 0 && Nullable.GetUnderlyingType(targetType) is not null)
            return null;

        if (underlyingType.IsEnum)
        {
            return long.TryParse(valueString, NumberStyles.Integer, CultureInfo.InvariantCulture, out var enumValue)
                ? Enum.ToObject(underlyingType, enumValue)
                : Enum.Parse(underlyingType, valueString, ignoreCase: true);
        }

        if (underlyingType == typeof(DateTime))
        {
            if (DateTime.TryParse(valueString, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var dt))
                return dt;
            return null;
        }

        if (underlyingType == typeof(DateTimeOffset))
        {
            if (DateTimeOffset.TryParse(valueString, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var dto))
                return dto;
            return null;
        }

        if (underlyingType == typeof(bool))
        {
            if (bool.TryParse(valueString, out var b))
                return b;
            return valueString == "1";
        }

        if (underlyingType == typeof(Guid))
        {
            if (Guid.TryParse(valueString, out var g))
                return g;
            return null;
        }

        return Convert.ChangeType(valueString, underlyingType, CultureInfo.InvariantCulture);
    }

    public void Dispose()
    {
        // IConnectionMultiplexer 由 DI 容器管理生命周期，此处不释放
    }
}
