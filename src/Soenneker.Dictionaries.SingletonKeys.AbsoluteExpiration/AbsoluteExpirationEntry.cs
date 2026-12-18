using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace Soenneker.Dictionaries.SingletonKeys.AbsoluteExpiration;

internal sealed class AbsoluteExpirationEntry<TKey, TValue>(TKey key, DateTimeOffset started)
{
    internal TKey Key { get; } = key;
    internal DateTimeOffset Started { get; } = started;
    internal TaskCompletionSource<TValue> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal LinkedListNode<AbsoluteExpirationEntry<TKey, TValue>>? Node { get; set; }
}
