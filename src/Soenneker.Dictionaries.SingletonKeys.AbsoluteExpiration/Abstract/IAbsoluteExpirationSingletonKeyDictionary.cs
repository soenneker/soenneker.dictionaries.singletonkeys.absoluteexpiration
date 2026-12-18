using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;

namespace Soenneker.Dictionaries.SingletonKeys.AbsoluteExpiration.Abstract;

/// <summary>
/// Shares one initialization per key. Reads never extend the fixed lifetime.
/// Expiration is checked on access. Values are caller-owned and are never disposed by this dictionary.
/// </summary>
public interface IAbsoluteExpirationSingletonKeyDictionary<TKey, TValue> where TKey : notnull
{
    /// <summary>Maximum age measured from the start of initialization.</summary>
    TimeSpan AbsoluteExpiration { get; }

    /// <summary>Maximum number of completed values retained. Pending factories do not count against this limit.</summary>
    int Capacity { get; }

    /// <summary>
    /// Returns a live value or joins the shared factory. Canceling a wait does not cancel initialization for other callers.
    /// Failed initializations can be retried. A factory must not depend on its own key.
    /// </summary>
    ValueTask<TValue> Get(TKey key, CancellationToken cancellationToken = default);

    /// <summary>Gets a value using a synchronous factory. Throws for asynchronous factories to prevent sync-over-async deadlocks.</summary>
    TValue GetSync(TKey key, CancellationToken cancellationToken = default);

    /// <summary>Returns a live, completed value without starting or waiting for initialization.</summary>
    bool TryGet(TKey key, [MaybeNullWhen(false)] out TValue value);

    /// <summary>Invalidates a key. An existing factory can finish for its callers but cannot restore the removed entry.</summary>
    bool RemoveSync(TKey key);

    /// <summary>Invalidates every key, including pending initializations.</summary>
    void ClearSync();
}
