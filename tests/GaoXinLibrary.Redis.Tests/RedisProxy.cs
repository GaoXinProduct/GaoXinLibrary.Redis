using System.Reflection;

namespace GaoXinLibrary.Redis.Tests;

internal class RedisProxy<T> : DispatchProxy where T : class
{
    private readonly Dictionary<string, Func<object?[], object?>> _handlers = new();

    public IReadOnlyList<MethodCall> Calls => _calls;

    private readonly List<MethodCall> _calls = [];

    public static T Create(out RedisProxy<T> proxy)
    {
        var instance = DispatchProxy.Create<T, RedisProxy<T>>();
        proxy = (RedisProxy<T>)(object)instance;
        return instance;
    }

    public void On(string methodName, Func<object?[], object?> handler)
    {
        _handlers[methodName] = handler;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);

        var arguments = args ?? [];
        _calls.Add(new MethodCall(targetMethod.Name, arguments));

        if (_handlers.TryGetValue(targetMethod.Name, out var handler))
        {
            return handler(arguments);
        }

        return GetDefaultValue(targetMethod.ReturnType);
    }

    private static object? GetDefaultValue(Type returnType)
    {
        if (returnType == typeof(void)) return null;

        if (returnType.IsGenericType && returnType.GetGenericTypeDefinition() == typeof(Task<>))
        {
            var resultType = returnType.GetGenericArguments()[0];
            var result = resultType.IsValueType ? Activator.CreateInstance(resultType) : null;
            return typeof(Task).GetMethod(nameof(Task.FromResult))!
                .MakeGenericMethod(resultType)
                .Invoke(null, [result]);
        }

        if (returnType == typeof(Task)) return Task.CompletedTask;
        if (returnType == typeof(ValueTask)) return ValueTask.CompletedTask;

        if (returnType.IsGenericType && returnType.GetGenericTypeDefinition() == typeof(ValueTask<>))
        {
            var resultType = returnType.GetGenericArguments()[0];
            var result = resultType.IsValueType ? Activator.CreateInstance(resultType) : null;
            return Activator.CreateInstance(returnType, result);
        }

        return returnType.IsValueType ? Activator.CreateInstance(returnType) : null;
    }
}

internal sealed record MethodCall(string Name, object?[] Arguments);
