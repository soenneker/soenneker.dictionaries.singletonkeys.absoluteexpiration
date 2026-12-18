using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Soenneker.Extensions.ValueTask;
using Soenneker.Dictionaries.SingletonKeys.AbsoluteExpiration.Abstract;

namespace Soenneker.Dictionaries.SingletonKeys.AbsoluteExpiration;

public sealed class AbsoluteExpirationSingletonKeyDictionary<TKey, TValue> : IAbsoluteExpirationSingletonKeyDictionary<TKey, TValue> where TKey : notnull
{
    private readonly Lock _gate = new();
    private readonly Dictionary<TKey, AbsoluteExpirationEntry<TKey, TValue>> _entries;
    private readonly LinkedList<AbsoluteExpirationEntry<TKey, TValue>> _completed = new();
    private readonly Func<TKey, ValueTask<TValue>> _factory;
    private readonly TimeProvider _clock;
    private readonly bool _synchronous;

    public TimeSpan AbsoluteExpiration { get; }
    public int Capacity { get; }

    public AbsoluteExpirationSingletonKeyDictionary(TimeSpan absoluteExpiration, Func<TKey, TValue> factory,
        int capacity = 1024, TimeProvider? timeProvider = null, IEqualityComparer<TKey>? comparer = null)
        : this(absoluteExpiration, key => ValueTask.FromResult(factory(key)), capacity, timeProvider, comparer)
    {
        ArgumentNullException.ThrowIfNull(factory);
        _synchronous = true;
    }

    public AbsoluteExpirationSingletonKeyDictionary(TimeSpan absoluteExpiration, Func<TKey, ValueTask<TValue>> factory,
        int capacity = 1024, TimeProvider? timeProvider = null, IEqualityComparer<TKey>? comparer = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(absoluteExpiration, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentNullException.ThrowIfNull(factory);
        AbsoluteExpiration = absoluteExpiration;
        Capacity = capacity;
        _factory = factory;
        _clock = timeProvider ?? TimeProvider.System;
        _entries = new Dictionary<TKey, AbsoluteExpirationEntry<TKey, TValue>>(comparer);
    }

    public ValueTask<TValue> Get(TKey key, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        AbsoluteExpirationEntry<TKey, TValue> entry;
        lock (_gate)
        {
            DateTimeOffset now = _clock.GetUtcNow();
            if (Find(key, now, out var existing))
                return Wait(existing, cancellationToken);

            entry = new AbsoluteExpirationEntry<TKey, TValue>(key, now);
            _entries.Add(key, entry);
        }

        // Never execute the caller's factory while holding the dictionary lock.
        _ = Initialize(entry);
        return Wait(entry, cancellationToken);
    }

    public TValue GetSync(TKey key, CancellationToken cancellationToken = default)
    {
        if (!_synchronous)
            throw new InvalidOperationException("Use Get with an asynchronous factory.");

        return Get(key, cancellationToken).GetAwaiter().GetResult();
    }

    public bool TryGet(TKey key, [MaybeNullWhen(false)] out TValue value)
    {
        lock (_gate)
        {
            if (Find(key, _clock.GetUtcNow(), out var entry) && entry.Node != null)
            {
                value = entry.Completion.Task.Result;
                return true;
            }

            value = default;
            return false;
        }
    }

    private bool Find(TKey key, DateTimeOffset now, [NotNullWhen(true)] out AbsoluteExpirationEntry<TKey, TValue>? entry)
    {
        if (!_entries.TryGetValue(key, out entry))
            return false;

        if (entry.Node == null || now - entry.Started < AbsoluteExpiration)
            return true;

        _completed.Remove(entry.Node);
        _entries.Remove(key);
        entry = null;
        return false;
    }

    private static ValueTask<TValue> Wait(AbsoluteExpirationEntry<TKey, TValue> entry, CancellationToken cancellationToken)
    {
        Task<TValue> task = entry.Completion.Task;
        return task.IsCompletedSuccessfully ? ValueTask.FromResult(task.Result) : new ValueTask<TValue>(task.WaitAsync(cancellationToken));
    }

    private async Task Initialize(AbsoluteExpirationEntry<TKey, TValue> entry)
    {
        try
        {
            TValue value = await _factory(entry.Key).NoSync();
            lock (_gate)
            {
                if (_entries.TryGetValue(entry.Key, out var current) && ReferenceEquals(current, entry))
                {
                    if (_clock.GetUtcNow() - entry.Started >= AbsoluteExpiration)
                        _entries.Remove(entry.Key);
                    else
                    {
                        if (_completed.Count == Capacity)
                        {
                            _entries.Remove(_completed.First!.Value.Key);
                            _completed.RemoveFirst();
                        }

                        entry.Node = _completed.AddLast(entry);
                    }
                }

                entry.Completion.SetResult(value);
            }
        }
        catch (Exception ex)
        {
            lock (_gate)
            {
                if (_entries.TryGetValue(entry.Key, out var current) && ReferenceEquals(current, entry))
                    _entries.Remove(entry.Key);
            }

            if (ex is OperationCanceledException canceled)
                entry.Completion.SetCanceled(canceled.CancellationToken);
            else
                entry.Completion.SetException(ex);
        }
    }

    public bool RemoveSync(TKey key)
    {
        lock (_gate)
        {
            if (!_entries.Remove(key, out var entry))
                return false;

            if (entry.Node != null)
                _completed.Remove(entry.Node);

            return true;
        }
    }

    public void ClearSync()
    {
        lock (_gate)
        {
            _entries.Clear();
            _completed.Clear();
        }
    }
}
