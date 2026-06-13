using System.Linq.Expressions;
using System.Net;
using StackExchange.Redis;

namespace GaoXinLibrary.Redis;

/// <summary>
/// Redis 服务接口
/// </summary>
public interface IRedisService
{
    // ==================== 基础 Key 操作 ====================

    /// <summary>获取底层 IDatabase 实例</summary>
    IDatabase GetDatabase();

    /// <summary>获取底层 IConnectionMultiplexer 实例</summary>
    IConnectionMultiplexer GetConnectionMultiplexer();

    /// <summary>检查 Key 是否存在</summary>
    Task<bool> KeyExistsAsync(string key);

    /// <summary>删除指定 Key</summary>
    Task<bool> DeleteAsync(string key);

    /// <summary>批量删除多个 Key</summary>
    Task<long> DeleteAsync(params string[] keys);

    /// <summary>通配符批量删除 Key（基于 SCAN 分批遍历）</summary>
    Task<long> DeleteByPatternAsync(string pattern);

    /// <summary>使用 SCAN 安全遍历匹配的 Key（生产环境推荐替代 KEYS）</summary>
    IAsyncEnumerable<string> ScanKeysAsync(string pattern, int pageSize = 250);

    /// <summary>设置 Key 的过期时间</summary>
    Task<bool> KeyExpireAsync(string key, TimeSpan expiry);

    /// <summary>设置 Key 在指定时间点过期</summary>
    Task<bool> KeyExpireAtAsync(string key, DateTime expireAt);

    /// <summary>移除 Key 的过期时间（持久化）</summary>
    Task<bool> KeyPersistAsync(string key);

    /// <summary>获取 Key 的剩余过期时间</summary>
    Task<TimeSpan?> KeyTimeToLiveAsync(string key);

    /// <summary>获取 Key 的数据类型</summary>
    Task<RedisType> KeyTypeAsync(string key);

    /// <summary>重命名 Key</summary>
    Task<bool> KeyRenameAsync(string oldKey, string newKey);

    /// <summary>随机返回一个 Key（配置 KeyPrefix 时返回不含前缀的 Key）</summary>
    Task<string?> KeyRandomAsync();

    /// <summary>以 DUMP 格式序列化 Key 的值</summary>
    Task<byte[]?> KeyDumpAsync(string key);

    /// <summary>从 DUMP 格式反序列化恢复 Key（RESTORE）</summary>
    Task KeyRestoreAsync(string key, byte[] value, TimeSpan? expiry = null);

    /// <summary>复制 Key 到新 Key（COPY，Redis 6.2+）</summary>
    Task<bool> KeyCopyAsync(string sourceKey, string destinationKey, bool replace = false);

    /// <summary>获取 Key 的空闲时间（OBJECT IDLETIME）</summary>
    Task<TimeSpan?> KeyIdleTimeAsync(string key);

    /// <summary>批量触碰 Key 更新访问时间（TOUCH）</summary>
    Task<long> KeyTouchAsync(params string[] keys);

    /// <summary>异步非阻塞删除 Key（UNLINK）</summary>
    Task<long> KeyUnlinkAsync(params string[] keys);

    // ==================== String 操作 ====================

    /// <summary>设置字符串缓存（JSON 序列化）</summary>
    Task SetAsync<T>(string key, T value, TimeSpan? expiry = null);

    /// <summary>获取字符串缓存（JSON 反序列化）</summary>
    Task<T?> GetAsync<T>(string key);

    /// <summary>设置原始字符串值</summary>
    Task SetStringAsync(string key, string value, TimeSpan? expiry = null);

    /// <summary>获取原始字符串值</summary>
    Task<string?> GetStringAsync(string key);

    /// <summary>仅当 Key 不存在时设置（SET NX）</summary>
    Task<bool> SetIfNotExistsAsync<T>(string key, T value, TimeSpan? expiry = null);

    /// <summary>设置新值并返回旧值（GETSET）</summary>
    Task<T?> GetSetAsync<T>(string key, T newValue);

    /// <summary>追加字符串（APPEND）</summary>
    Task<long> StringAppendAsync(string key, string value);

    /// <summary>获取字符串指定范围（GETRANGE）</summary>
    Task<string?> StringGetRangeAsync(string key, long start, long end);

    /// <summary>获取字符串长度（STRLEN）</summary>
    Task<long> StringLengthAsync(string key);

    /// <summary>批量设置多个键值对（MSET）</summary>
    Task SetMultipleAsync(KeyValuePair<string, string>[] pairs);

    /// <summary>批量获取多个键的值（MGET）</summary>
    Task<string?[]> GetMultipleAsync(params string[] keys);

    /// <summary>原子递增（整数）</summary>
    Task<long> IncrementAsync(string key, long value = 1);

    /// <summary>原子递减（整数）</summary>
    Task<long> DecrementAsync(string key, long value = 1);

    /// <summary>原子递增（浮点数）</summary>
    Task<double> IncrementAsync(string key, double value);

    /// <summary>获取字符串值及其过期时间（GET + TTL 原子操作）</summary>
    Task<RedisValueWithExpiry> StringGetWithExpiryAsync(string key);

    /// <summary>获取并删除字符串值（GETDEL，Redis 6.2+）</summary>
    Task<string?> StringGetDeleteAsync(string key);

    /// <summary>覆盖字符串指定偏移位置的值（SETRANGE）</summary>
    Task<long> StringSetRangeAsync(string key, long offset, string value);

    // ==================== Bitmap（位图）操作 ====================

    /// <summary>设置指定偏移位的值（SETBIT）</summary>
    Task<bool> StringSetBitAsync(string key, long offset, bool bit);

    /// <summary>获取指定偏移位的值（GETBIT）</summary>
    Task<bool> StringGetBitAsync(string key, long offset);

    /// <summary>统计字符串中被设置为 1 的位数量（BITCOUNT）</summary>
    Task<long> StringBitCountAsync(string key, long start = 0, long end = -1);

    /// <summary>对多个 Key 执行位运算并将结果存储到目标 Key（BITOP AND/OR/XOR/NOT）</summary>
    Task<long> StringBitOperationAsync(Bitwise operation, string destinationKey, params string[] keys);

    /// <summary>查找第一个被设置为指定值的位的位置（BITPOS）</summary>
    Task<long> StringBitPositionAsync(string key, bool bit, long start = 0, long end = -1);

    // ==================== Hash 操作 ====================

    /// <summary>设置整个 Hash（原始 HashEntry 数组）</summary>
    Task HashSetAsync(string key, HashEntry[] hashEntries);

    /// <summary>将实体对象写入 Hash（每个属性映射为一个 Field）</summary>
    Task HashSetAsync<T>(string key, T entity) where T : class;

    /// <summary>从 Hash 读取完整实体对象</summary>
    Task<T?> HashGetAsync<T>(string key) where T : new();

    /// <summary>获取 Hash 所有字段和值</summary>
    Task<HashEntry[]> HashGetAllAsync(string key);

    /// <summary>获取 Hash 所有字段名</summary>
    Task<string[]> HashKeysAsync(string key);

    /// <summary>获取 Hash 所有字段值</summary>
    Task<RedisValue[]> HashValuesAsync(string key);

    /// <summary>获取 Hash 字段数量</summary>
    Task<long> HashLengthAsync(string key);

    /// <summary>获取 Hash 中单个字段的值（通过表达式指定字段）</summary>
    Task<TField?> HashGetFieldAsync<T, TField>(string key, Expression<Func<T, TField>> fieldExpression);

    /// <summary>批量获取 Hash 中多个字段的值</summary>
    Task<TField?[]> HashGetFieldsAsync<T, TField>(string key, params Expression<Func<T, TField>>[] fieldExpressions);

    /// <summary>设置 Hash 中单个字段的值（通过表达式指定字段）</summary>
    Task HashSetFieldAsync<T, TField>(string key, Expression<Func<T, TField>> fieldExpression, TField value);

    /// <summary>Hash 字段原子递增</summary>
    Task<double> HashIncrementAsync(string key, string field, double value = 1);

    /// <summary>Hash 字段原子递增（通过表达式指定字段）</summary>
    Task<TField> HashIncrementAsync<T, TField>(string key, Expression<Func<T, TField>> fieldExpression, double value);

    /// <summary>Hash 字段原子递减（通过表达式指定字段）</summary>
    Task<TField> HashDecrementAsync<T, TField>(string key, Expression<Func<T, TField>> fieldExpression, double value);

    /// <summary>批量 Hash 字段递增（多个 Key 的同一字段，Pipeline 单次往返）</summary>
    Task HashIncrementBatchAsync<T, TField>(Expression<Func<T, TField>> fieldExpression, string keyPrefix, Dictionary<int, int> increments);

    /// <summary>删除 Hash 中指定字段</summary>
    Task<bool> HashDeleteFieldAsync(string key, string field);

    /// <summary>删除 Hash 中多个字段</summary>
    Task<long> HashDeleteFieldsAsync(string key, params string[] fields);

    /// <summary>检查 Hash 中指定字段是否存在</summary>
    Task<bool> HashFieldExistsAsync(string key, string field);

    /// <summary>使用 HSCAN 遍历 Hash 字段</summary>
    IAsyncEnumerable<HashEntry> HashScanAsync(string key, string pattern = "*", int pageSize = 250);

    // ==================== Hash 批量操作（Pipeline） ====================

    /// <summary>批量获取多个 Key 的 Hash 单字段值（Pipeline）</summary>
    Task<TField?[]> HashGetFieldBatchAsync<T, TField>(IList<string> keys, Expression<Func<T, TField>> fieldExpression);

    /// <summary>批量获取多个 Key 的完整 Hash 对象（Pipeline）</summary>
    Task<T?[]> HashGetBatchAsync<T>(IList<string> keys) where T : new();

    // ==================== List 操作 ====================

    /// <summary>从左侧推入元素（LPUSH）</summary>
    Task<long> ListLeftPushAsync<T>(string key, T value);

    /// <summary>从右侧推入元素（RPUSH）</summary>
    Task<long> ListRightPushAsync<T>(string key, T value);

    /// <summary>批量从左侧推入多个元素</summary>
    Task<long> ListLeftPushAsync<T>(string key, IEnumerable<T> values);

    /// <summary>批量从右侧推入多个元素</summary>
    Task<long> ListRightPushAsync<T>(string key, IEnumerable<T> values);

    /// <summary>从左侧弹出元素（LPOP）</summary>
    Task<T?> ListLeftPopAsync<T>(string key);

    /// <summary>从右侧弹出元素（RPOP）</summary>
    Task<T?> ListRightPopAsync<T>(string key);

    /// <summary>获取列表指定范围的元素（LRANGE）</summary>
    Task<T[]> ListRangeAsync<T>(string key, long start = 0, long stop = -1);

    /// <summary>获取列表长度（LLEN）</summary>
    Task<long> ListLengthAsync(string key);

    /// <summary>获取列表指定索引位置的元素（LINDEX）</summary>
    Task<T?> ListGetByIndexAsync<T>(string key, long index);

    /// <summary>设置列表指定索引位置的值（LSET）</summary>
    Task ListSetByIndexAsync<T>(string key, long index, T value);

    /// <summary>在指定元素前后插入新元素（LINSERT）</summary>
    Task<long> ListInsertAsync<T>(string key, T pivot, T value, bool insertBefore = true);

    /// <summary>移除列表中指定数量的匹配元素（LREM）</summary>
    Task<long> ListRemoveAsync<T>(string key, T value, long count = 0);

    /// <summary>修剪列表，只保留指定范围内的元素（LTRIM）</summary>
    Task ListTrimAsync(string key, long start, long stop);

    /// <summary>从源列表右侧弹出并推入目标列表左侧（RPOPLPUSH）</summary>
    Task<T?> ListMoveAsync<T>(string sourceKey, string destinationKey);

    /// <summary>查找元素在列表中的位置（LPOS，Redis 6.0.6+）</summary>
    Task<long?> ListPositionAsync<T>(string key, T value, long rank = 1, long maxLength = 0);

    // ==================== Set 操作 ====================

    /// <summary>添加成员到集合（SADD）</summary>
    Task<bool> SetAddAsync<T>(string key, T value);

    /// <summary>批量添加成员到集合</summary>
    Task<long> SetAddAsync<T>(string key, IEnumerable<T> values);

    /// <summary>从集合移除成员（SREM）</summary>
    Task<bool> SetRemoveAsync<T>(string key, T value);

    /// <summary>批量从集合移除成员</summary>
    Task<long> SetRemoveAsync<T>(string key, IEnumerable<T> values);

    /// <summary>获取集合所有成员（SMEMBERS）</summary>
    Task<T[]> SetMembersAsync<T>(string key);

    /// <summary>检查成员是否在集合中（SISMEMBER）</summary>
    Task<bool> SetContainsAsync<T>(string key, T value);

    /// <summary>获取集合成员数量（SCARD）</summary>
    Task<long> SetLengthAsync(string key);

    /// <summary>随机弹出一个成员（SPOP）</summary>
    Task<T?> SetPopAsync<T>(string key);

    /// <summary>随机弹出多个成员</summary>
    Task<T[]> SetPopAsync<T>(string key, long count);

    /// <summary>随机返回一个成员（不删除，SRANDMEMBER）</summary>
    Task<T?> SetRandomMemberAsync<T>(string key);

    /// <summary>随机返回多个成员（不删除）</summary>
    Task<T[]> SetRandomMembersAsync<T>(string key, long count);

    /// <summary>获取多个集合的并集（SUNION）</summary>
    Task<T[]> SetUnionAsync<T>(params string[] keys);

    /// <summary>获取多个集合的交集（SINTER）</summary>
    Task<T[]> SetIntersectAsync<T>(params string[] keys);

    /// <summary>获取第一个集合与其他集合的差集（SDIFF）</summary>
    Task<T[]> SetDifferenceAsync<T>(params string[] keys);

    /// <summary>将并集结果存储到目标集合（SUNIONSTORE）</summary>
    Task<long> SetUnionStoreAsync(string destination, params string[] keys);

    /// <summary>将交集结果存储到目标集合（SINTERSTORE）</summary>
    Task<long> SetIntersectStoreAsync(string destination, params string[] keys);

    /// <summary>将差集结果存储到目标集合（SDIFFSTORE）</summary>
    Task<long> SetDifferenceStoreAsync(string destination, params string[] keys);

    /// <summary>将成员从源集合移动到目标集合（SMOVE）</summary>
    Task<bool> SetMoveAsync<T>(string sourceKey, string destinationKey, T value);

    /// <summary>使用 SSCAN 遍历集合成员</summary>
    IAsyncEnumerable<T> SetScanAsync<T>(string key, string pattern = "*", int pageSize = 250);

    // ==================== Sorted Set 操作 ====================

    /// <summary>添加成员到有序集合（ZADD）</summary>
    Task<bool> SortedSetAddAsync<T>(string key, T value, double score);

    /// <summary>批量添加成员到有序集合</summary>
    Task<long> SortedSetAddAsync(string key, SortedSetEntry[] entries);

    /// <summary>从有序集合移除成员（ZREM）</summary>
    Task<bool> SortedSetRemoveAsync<T>(string key, T value);

    /// <summary>批量从有序集合移除成员</summary>
    Task<long> SortedSetRemoveAsync<T>(string key, IEnumerable<T> values);

    /// <summary>获取成员的分数（ZSCORE）</summary>
    Task<double?> SortedSetScoreAsync<T>(string key, T value);

    /// <summary>获取成员的排名（ZRANK，从 0 开始，分数从低到高）</summary>
    Task<long?> SortedSetRankAsync<T>(string key, T value, Order order = Order.Ascending);

    /// <summary>成员分数递增（ZINCRBY）</summary>
    Task<double> SortedSetIncrementAsync<T>(string key, T value, double increment);

    /// <summary>成员分数递减</summary>
    Task<double> SortedSetDecrementAsync<T>(string key, T value, double decrement);

    /// <summary>获取有序集合成员数量（ZCARD）</summary>
    Task<long> SortedSetLengthAsync(string key);

    /// <summary>获取分数范围内的成员数量（ZCOUNT）</summary>
    Task<long> SortedSetCountAsync(string key, double min = double.NegativeInfinity, double max = double.PositiveInfinity);

    /// <summary>按排名范围获取成员（ZRANGE / ZREVRANGE）</summary>
    Task<T[]> SortedSetRangeByRankAsync<T>(string key, long start = 0, long stop = -1, Order order = Order.Ascending);

    /// <summary>按排名范围获取成员及分数</summary>
    Task<SortedSetEntry[]> SortedSetRangeByRankWithScoresAsync(string key, long start = 0, long stop = -1, Order order = Order.Ascending);

    /// <summary>按分数范围获取成员（ZRANGEBYSCORE / ZREVRANGEBYSCORE）</summary>
    Task<T[]> SortedSetRangeByScoreAsync<T>(string key, double min = double.NegativeInfinity, double max = double.PositiveInfinity, Order order = Order.Ascending, long skip = 0, long take = -1);

    /// <summary>按分数范围获取成员及分数</summary>
    Task<SortedSetEntry[]> SortedSetRangeByScoreWithScoresAsync(string key, double min = double.NegativeInfinity, double max = double.PositiveInfinity, Order order = Order.Ascending, long skip = 0, long take = -1);

    /// <summary>按分数范围移除成员（ZREMRANGEBYSCORE）</summary>
    Task<long> SortedSetRemoveRangeByScoreAsync(string key, double min, double max);

    /// <summary>按排名范围移除成员（ZREMRANGEBYRANK）</summary>
    Task<long> SortedSetRemoveRangeByRankAsync(string key, long start, long stop);

    /// <summary>弹出分数最小的成员（ZPOPMIN）</summary>
    Task<SortedSetEntry?> SortedSetPopMinAsync(string key);

    /// <summary>弹出分数最大的成员（ZPOPMAX）</summary>
    Task<SortedSetEntry?> SortedSetPopMaxAsync(string key);

    /// <summary>合并多个有序集合到目标 Key（ZUNIONSTORE）</summary>
    Task<long> SortedSetUnionStoreAsync(string destination, params string[] keys);

    /// <summary>取多个有序集合交集到目标 Key（ZINTERSTORE）</summary>
    Task<long> SortedSetIntersectStoreAsync(string destination, params string[] keys);

    /// <summary>按字典序范围获取成员（ZRANGEBYLEX）</summary>
    Task<RedisValue[]> SortedSetRangeByValueAsync(string key, RedisValue min = default, RedisValue max = default, Exclude exclude = Exclude.None, long skip = 0, long take = -1);

    /// <summary>获取字典序范围内的成员数量（ZLEXCOUNT）</summary>
    Task<long> SortedSetLengthByValueAsync(string key, RedisValue min, RedisValue max, Exclude exclude = Exclude.None);

    /// <summary>按字典序范围移除成员（ZREMRANGEBYLEX）</summary>
    Task<long> SortedSetRemoveRangeByValueAsync(string key, RedisValue min, RedisValue max, Exclude exclude = Exclude.None);

    /// <summary>批量获取多个成员的分数（ZMSCORE）</summary>
    Task<double?[]> SortedSetScoresAsync(string key, params RedisValue[] members);

    /// <summary>使用 ZSCAN 遍历有序集合成员</summary>
    IAsyncEnumerable<SortedSetEntry> SortedSetScanAsync(string key, string pattern = "*", int pageSize = 250);

    // ==================== HyperLogLog 操作 ====================

    /// <summary>添加元素到 HyperLogLog（PFADD）</summary>
    Task<bool> HyperLogLogAddAsync(string key, string value);

    /// <summary>批量添加元素到 HyperLogLog</summary>
    Task<bool> HyperLogLogAddAsync(string key, string[] values);

    /// <summary>获取 HyperLogLog 基数估算值（PFCOUNT）</summary>
    Task<long> HyperLogLogCountAsync(params string[] keys);

    /// <summary>合并多个 HyperLogLog（PFMERGE）</summary>
    Task HyperLogLogMergeAsync(string destination, params string[] sourceKeys);

    // ==================== Geo 地理位置操作 ====================

    /// <summary>添加地理位置（GEOADD）</summary>
    Task<bool> GeoAddAsync(string key, double longitude, double latitude, string member);

    /// <summary>批量添加地理位置</summary>
    Task<long> GeoAddAsync(string key, GeoEntry[] entries);

    /// <summary>获取成员的地理位置（GEOPOS）</summary>
    Task<GeoPosition?> GeoPositionAsync(string key, string member);

    /// <summary>计算两个成员之间的距离（GEODIST）</summary>
    Task<double?> GeoDistanceAsync(string key, string member1, string member2, GeoUnit unit = GeoUnit.Meters);

    /// <summary>获取成员的 GeoHash 值</summary>
    Task<string?> GeoHashAsync(string key, string member);

    /// <summary>搜索指定成员附近的地理位置（GEOSEARCH）</summary>
    Task<GeoRadiusResult[]> GeoSearchAsync(string key, string member, double radius, GeoUnit unit = GeoUnit.Meters, int count = -1, Order? order = null);

    /// <summary>搜索指定坐标附近的地理位置（GEOSEARCH）</summary>
    Task<GeoRadiusResult[]> GeoSearchAsync(string key, double longitude, double latitude, double radius, GeoUnit unit = GeoUnit.Meters, int count = -1, Order? order = null);

    /// <summary>从 Geo 集合中移除成员</summary>
    Task<bool> GeoRemoveAsync(string key, string member);

    /// <summary>批量获取多个成员的地理位置（GEOPOS）</summary>
    Task<GeoPosition?[]> GeoPositionsAsync(string key, params string[] members);

    /// <summary>批量获取多个成员的 GeoHash 值</summary>
    Task<string?[]> GeoHashesAsync(string key, params string[] members);

    // ==================== Stream 操作 ====================

    /// <summary>添加消息到 Stream（XADD）</summary>
    Task<string?> StreamAddAsync(string key, NameValueEntry[] fields, string? messageId = null, int? maxLength = null);

    /// <summary>添加单条消息到 Stream（简化版，单字段）</summary>
    Task<string?> StreamAddAsync(string key, string field, string value, string? messageId = null, int? maxLength = null);

    /// <summary>获取 Stream 长度（XLEN）</summary>
    Task<long> StreamLengthAsync(string key);

    /// <summary>获取 Stream 指定范围的消息（XRANGE）</summary>
    Task<StreamEntry[]> StreamRangeAsync(string key, string? minId = null, string? maxId = null, int? count = null);

    /// <summary>获取 Stream 指定范围的消息（逆序，XREVRANGE）</summary>
    Task<StreamEntry[]> StreamReverseRangeAsync(string key, string? maxId = null, string? minId = null, int? count = null);

    /// <summary>从 Stream 中读取消息（XREAD）</summary>
    Task<StreamEntry[]> StreamReadAsync(string key, string position = "0-0", int? count = null);

    /// <summary>删除 Stream 中的消息（XDEL）</summary>
    Task<long> StreamDeleteAsync(string key, params string[] messageIds);

    /// <summary>修剪 Stream 长度（XTRIM）</summary>
    Task<long> StreamTrimAsync(string key, int maxLength);

    /// <summary>获取 Stream 信息（XINFO STREAM）</summary>
    Task<StreamInfo> StreamInfoAsync(string key);

    /// <summary>创建消费者组（XGROUP CREATE）</summary>
    Task<bool> StreamCreateConsumerGroupAsync(string key, string groupName, string? position = null);

    /// <summary>从消费者组读取消息（XREADGROUP）</summary>
    Task<StreamEntry[]> StreamReadGroupAsync(string key, string groupName, string consumerName, string? position = null, int? count = null);

    /// <summary>确认消息已处理（XACK）</summary>
    Task<long> StreamAcknowledgeAsync(string key, string groupName, params string[] messageIds);

    /// <summary>获取消费者组的待处理消息摘要（XPENDING）</summary>
    Task<StreamPendingInfo> StreamPendingAsync(string key, string groupName);

    /// <summary>认领超时的待处理消息（XCLAIM）</summary>
    Task<StreamEntry[]> StreamClaimAsync(string key, string groupName, string consumerName, long minIdleTimeMs, params string[] messageIds);

    /// <summary>获取消费者组中消费者的信息（XINFO CONSUMERS）</summary>
    Task<StreamConsumerInfo[]> StreamConsumerInfoAsync(string key, string groupName);

    /// <summary>获取 Stream 的消费者组信息（XINFO GROUPS）</summary>
    Task<StreamGroupInfo[]> StreamGroupInfoAsync(string key);

    /// <summary>删除消费者组中的消费者（XGROUP DELCONSUMER）</summary>
    Task<long> StreamDeleteConsumerAsync(string key, string groupName, string consumerName);

    /// <summary>删除消费者组（XGROUP DESTROY）</summary>
    Task<bool> StreamDeleteConsumerGroupAsync(string key, string groupName);

    // ==================== 单 Redis 实例分布式锁 ====================

    /// <summary>
    /// 尝试获取分布式锁（单次尝试，SET NX PX 原子操作）。
    /// <para>调用方需自行生成唯一 value（推荐 <c>Guid.NewGuid().ToString("N")</c>），并在释放/续期时传入相同值。</para>
    /// </summary>
    /// <param name="key">锁的 Key</param>
    /// <param name="value">锁的唯一标识值</param>
    /// <param name="expiry">锁的过期时间（防止死锁）</param>
    /// <returns>是否成功获取锁</returns>
    Task<bool> LockAsync(string key, string value, TimeSpan expiry);

    /// <summary>
    /// 释放分布式锁（Lua 原子操作，仅当 value 匹配时才删除 Key，防止误删他人持有的锁）
    /// </summary>
    Task<bool> LockReleaseAsync(string key, string value);

    /// <summary>
    /// 续期分布式锁（Lua 原子操作，仅当 value 匹配时才延长过期时间）
    /// </summary>
    Task<bool> LockExtendAsync(string key, string value, TimeSpan expiry);

    /// <summary>
    /// 尝试获取单 Redis 实例分布式锁，支持自旋重试与随机退避。
    /// <para>每次重试之间添加随机抖动（jitter），避免多客户端同时竞争导致的惊群效应。</para>
    /// </summary>
    /// <param name="key">锁的 Key</param>
    /// <param name="value">锁的唯一标识值</param>
    /// <param name="expiry">锁的过期时间</param>
    /// <param name="retryCount">最大重试次数（默认 3 次）</param>
    /// <param name="retryDelay">重试基础延迟（默认 200ms，实际延迟 = retryDelay + 随机抖动）</param>
    /// <param name="cancellationToken">取消令牌</param>
    /// <returns>是否成功获取锁</returns>
    Task<bool> LockWithRetryAsync(string key, string value, TimeSpan expiry,
        int retryCount = 3, TimeSpan? retryDelay = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// 查询锁的当前持有者标识值（不获取锁，仅查看）
    /// </summary>
    /// <param name="key">锁的 Key</param>
    /// <returns>锁的 value，若锁不存在返回 null</returns>
    Task<string?> LockQueryAsync(string key);

    /// <summary>
    /// 获取锁 Key 的剩余存活时间
    /// </summary>
    /// <param name="key">锁的 Key</param>
    /// <returns>剩余 TTL，若 Key 不存在或无过期时间返回 null</returns>
    Task<TimeSpan?> LockTimeToLiveAsync(string key);

    /// <summary>
    /// 获取自动续期的分布式锁句柄（Watchdog 模式，单次尝试）。
    /// <para>锁句柄内部自动生成唯一 value，并通过后台定时器自动续期。</para>
    /// <para>使用 <c>await using</c> 确保作用域结束时自动释放锁。</para>
    /// </summary>
    /// <param name="key">锁的 Key</param>
    /// <param name="expiry">锁的过期时间</param>
    /// <param name="renewInterval">自动续期间隔（默认 expiry / 3）</param>
    /// <param name="cancellationToken">取消令牌</param>
    /// <returns>锁句柄，获取失败返回 null</returns>
    Task<IDistributedLock?> AcquireLockAsync(string key, TimeSpan expiry,
        TimeSpan? renewInterval = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// 获取自动续期的分布式锁句柄（Watchdog 模式 + 自旋重试）。
    /// <para>结合随机退避重试与 Watchdog 自动续期，适用于高竞争场景。</para>
    /// </summary>
    /// <param name="key">锁的 Key</param>
    /// <param name="expiry">锁的过期时间</param>
    /// <param name="retryCount">最大重试次数</param>
    /// <param name="retryDelay">重试基础延迟（默认 200ms）</param>
    /// <param name="renewInterval">自动续期间隔（默认 expiry / 3）</param>
    /// <param name="cancellationToken">取消令牌</param>
    /// <returns>锁句柄，获取失败返回 null</returns>
    Task<IDistributedLock?> AcquireLockAsync(string key, TimeSpan expiry,
        int retryCount, TimeSpan? retryDelay = null, TimeSpan? renewInterval = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// 在分布式锁保护下执行操作（自动获取 → 自动续期 → 执行 → 自动释放）。
    /// <para>传入的 <see cref="CancellationToken"/> 会在外部取消或锁丢失时被触发。</para>
    /// </summary>
    /// <param name="key">锁的 Key</param>
    /// <param name="expiry">锁的过期时间</param>
    /// <param name="action">要执行的异步操作（参数为联合取消令牌）</param>
    /// <param name="retryCount">最大重试次数（默认 3 次）</param>
    /// <param name="retryDelay">重试基础延迟（默认 200ms）</param>
    /// <param name="cancellationToken">取消令牌</param>
    /// <exception cref="InvalidOperationException">无法获取锁时抛出</exception>
    Task ExecuteWithLockAsync(string key, TimeSpan expiry, Func<CancellationToken, Task> action,
        int retryCount = 3, TimeSpan? retryDelay = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// 在分布式锁保护下执行操作并返回结果（自动获取 → 自动续期 → 执行 → 自动释放）。
    /// <para>传入的 <see cref="CancellationToken"/> 会在外部取消或锁丢失时被触发。</para>
    /// </summary>
    /// <typeparam name="T">返回值类型</typeparam>
    /// <param name="key">锁的 Key</param>
    /// <param name="expiry">锁的过期时间</param>
    /// <param name="func">要执行的异步操作（参数为联合取消令牌）</param>
    /// <param name="retryCount">最大重试次数（默认 3 次）</param>
    /// <param name="retryDelay">重试基础延迟（默认 200ms）</param>
    /// <param name="cancellationToken">取消令牌</param>
    /// <returns>操作返回值</returns>
    /// <exception cref="InvalidOperationException">无法获取锁时抛出</exception>
    Task<T> ExecuteWithLockAsync<T>(string key, TimeSpan expiry, Func<CancellationToken, Task<T>> func,
        int retryCount = 3, TimeSpan? retryDelay = null, CancellationToken cancellationToken = default);

    // ==================== 发布/订阅 ====================

    /// <summary>发布消息到指定频道</summary>
    Task<long> PublishAsync(string channel, string message);

    /// <summary>发布 JSON 序列化消息到指定频道</summary>
    Task<long> PublishAsync<T>(string channel, T message);

    /// <summary>订阅指定频道</summary>
    Task SubscribeAsync(string channel, Action<RedisChannel, RedisValue> handler);

    /// <summary>使用通配符模式订阅频道（PSUBSCRIBE）</summary>
    Task SubscribePatternAsync(string pattern, Action<RedisChannel, RedisValue> handler);

    /// <summary>取消订阅指定频道</summary>
    Task UnsubscribeAsync(string channel);

    /// <summary>取消模式订阅</summary>
    Task UnsubscribePatternAsync(string pattern);

    // ==================== 事务操作 ====================

    /// <summary>创建 Redis 事务（MULTI/EXEC），支持条件（WATCH）</summary>
    ITransaction CreateTransaction();

    /// <summary>
    /// 执行带条件的事务：仅当所有条件满足时才提交
    /// </summary>
    /// <param name="conditions">事务条件列表（如 Key 存在/不存在、值相等等）</param>
    /// <param name="operations">事务中的操作</param>
    /// <returns>事务是否提交成功</returns>
    Task<bool> ExecuteTransactionAsync(Func<ITransaction, Condition[]> conditions, Func<ITransaction, Task[]> operations);

    // ==================== Lua 脚本 ====================

    /// <summary>执行 Lua 脚本</summary>
    Task<RedisResult> ScriptEvaluateAsync(string script, RedisKey[]? keys = null, RedisValue[]? values = null);

    /// <summary>执行预加载的 Lua 脚本（EVALSHA，避免重复传输脚本内容）</summary>
    Task<RedisResult> ScriptEvaluateAsync(byte[] scriptHash, RedisKey[]? keys = null, RedisValue[]? values = null);

    /// <summary>加载 Lua 脚本到 Redis 服务器（SCRIPT LOAD）</summary>
    Task<byte[]> ScriptLoadAsync(string script);

    // ==================== Pipeline 批量操作 ====================

    /// <summary>执行批量操作（Pipeline，单次网络往返）</summary>
    Task ExecuteBatchAsync(params Func<IBatch, Task>[] operations);

    // ==================== 服务器操作 ====================

    /// <summary>获取 Redis 服务器信息</summary>
    Task<string> ServerInfoAsync(EndPoint? endpoint = null);

    /// <summary>获取数据库大小（当前数据库 Key 数量）</summary>
    Task<long> DatabaseSizeAsync(EndPoint? endpoint = null);

    /// <summary>获取最近一次成功持久化的时间</summary>
    Task<DateTime> LastSaveAsync(EndPoint? endpoint = null);

    /// <summary>获取 Redis 服务器时间</summary>
    Task<DateTime> ServerTimeAsync(EndPoint? endpoint = null);

    /// <summary>清空当前数据库（FLUSHDB，需要 AllowAdmin=true）</summary>
    Task FlushDatabaseAsync(EndPoint? endpoint = null);

    /// <summary>获取慢查询日志</summary>
    Task<RedisResult> SlowLogGetAsync(int count = 10, EndPoint? endpoint = null);

    // ==================== 原始命令执行 ====================

    /// <summary>执行任意 Redis 命令（用于 SDK 未直接支持的命令）</summary>
    Task<RedisResult> ExecuteAsync(string command, params object[] args);

    // ==================== 额外服务器操作 ====================

    /// <summary>获取客户端连接列表（CLIENT LIST）</summary>
    Task<ClientInfo[]> ClientListAsync(EndPoint? endpoint = null);

    /// <summary>获取服务器配置项（CONFIG GET）</summary>
    Task<KeyValuePair<string, string>[]> ConfigGetAsync(string pattern = "*", EndPoint? endpoint = null);

    /// <summary>设置服务器配置项（CONFIG SET）</summary>
    Task ConfigSetAsync(string key, string value, EndPoint? endpoint = null);

    /// <summary>清除服务器上所有已加载的脚本缓存（SCRIPT FLUSH）</summary>
    Task ScriptFlushAsync(EndPoint? endpoint = null);
}
