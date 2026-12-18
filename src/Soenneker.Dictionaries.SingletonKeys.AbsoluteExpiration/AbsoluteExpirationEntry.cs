using System;
using System.Threading.Tasks;

namespace Soenneker.Dictionaries.SingletonKeys.AbsoluteExpiration;

internal sealed class AbsoluteExpirationEntry<TKey, TValue>(TKey key, DateTimeOffset started)
{
    internal TKey Key { get; } = key;
    internal DateTimeOffset Started { get; } = started;

    // Value is written once, before the release write to Ready. Readers never follow the links.
    internal TValue Value = default!;
    internal volatile bool Ready;

    // The dictionary's mutation lock protects the remaining fields.
    internal TaskCompletionSource<TValue>? Waiters;
    internal AbsoluteExpirationEntry<TKey, TValue>? Previous;
    internal AbsoluteExpirationEntry<TKey, TValue>? Next;
}
