using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Soenneker.Dictionaries.SingletonKeys.AbsoluteExpiration.Abstract;
using Soenneker.Extensions.ValueTask;

namespace Soenneker.Dictionaries.SingletonKeys.AbsoluteExpiration;

public sealed class AbsoluteExpirationSingletonKeyDictionary<TKey, TValue> : IAbsoluteExpirationSingletonKeyDictionary<TKey, TValue> where TKey : notnull
{
    private readonly Lock _gate = new();
    private readonly ConcurrentDictionary<TKey, AbsoluteExpirationEntry<TKey, TValue>> _entries;
    private readonly Func<TKey, ValueTask<TValue>> _factory;
    private readonly TimeProvider _clock;
    private readonly bool _synchronous;
    private readonly TimeSpan _sweepInterval;
    private AbsoluteExpirationEntry<TKey, TValue>? _first;
    private AbsoluteExpirationEntry<TKey, TValue>? _last;
    private ITimer? _timer;
    private bool _disposed;
    private int _count;

    public int Count => Volatile.Read(ref _count);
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
        _entries = new ConcurrentDictionary<TKey, AbsoluteExpirationEntry<TKey, TValue>>(comparer);
        _sweepInterval = TimeSpan.FromTicks(Math.Clamp(absoluteExpiration.Ticks, TimeSpan.TicksPerSecond, TimeSpan.TicksPerDay));
    }

    public ValueTask<TValue> Get(TKey key, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return TryGet(key, out TValue? value) ? ValueTask.FromResult(value) : GetSlow(key, cancellationToken);
    }

    public TValue GetSync(TKey key, CancellationToken cancellationToken = default)
    {
        if (!_synchronous)
            throw new InvalidOperationException("Use Get with an asynchronous factory.");

        cancellationToken.ThrowIfCancellationRequested();
        return TryGet(key, out TValue? value) ? value : GetSlow(key, cancellationToken).GetAwaiter().GetResult();
    }

    public bool TryGet(TKey key, [MaybeNullWhen(false)] out TValue value)
    {
        if (_entries.TryGetValue(key, out var entry) && entry.Ready && _clock.GetUtcNow() - entry.Started < AbsoluteExpiration)
        {
            value = entry.Value;
            return true;
        }

        value = default;
        return false;
    }

    private ValueTask<TValue> GetSlow(TKey key, CancellationToken cancellationToken)
    {
        AbsoluteExpirationEntry<TKey, TValue> entry;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            DateTimeOffset now = _clock.GetUtcNow();
            if (_entries.TryGetValue(key, out var existing))
            {
                if (!existing.Ready)
                    return new ValueTask<TValue>(GetWaiters(existing).Task.WaitAsync(cancellationToken));

                if (now - existing.Started < AbsoluteExpiration)
                    return ValueTask.FromResult(existing.Value);

                Unlink(existing);
            }

            entry = new AbsoluteExpirationEntry<TKey, TValue>(key, now);
            _entries[key] = entry;
        }

        // Invoke user code outside the lock. Even asynchronous factories can complete inline.
        try
        {
            ValueTask<TValue> initialization = _factory(key);
            if (!initialization.IsCompletedSuccessfully)
            {
                Task<TValue> pending;
                lock (_gate)
                    pending = GetWaiters(entry).Task;

                _ = FinishAsync(entry, initialization);
                return new ValueTask<TValue>(pending.WaitAsync(cancellationToken));
            }

            TValue value = initialization.Result;
            Complete(entry, value);
            return ValueTask.FromResult(value);
        }
        catch (Exception ex)
        {
            Fail(entry, ex);
            return ex is OperationCanceledException canceled && canceled.CancellationToken.IsCancellationRequested
                ? ValueTask.FromCanceled<TValue>(canceled.CancellationToken)
                : ValueTask.FromException<TValue>(ex);
        }
    }

    private static TaskCompletionSource<TValue> GetWaiters(AbsoluteExpirationEntry<TKey, TValue> entry)
        => entry.Waiters ??= new TaskCompletionSource<TValue>(TaskCreationOptions.RunContinuationsAsynchronously);

    private async Task FinishAsync(AbsoluteExpirationEntry<TKey, TValue> entry, ValueTask<TValue> initialization)
    {
        try
        {
            TValue value = await initialization.NoSync();
            Complete(entry, value);
        }
        catch (Exception ex)
        {
            Fail(entry, ex);
        }
    }

    private void Complete(AbsoluteExpirationEntry<TKey, TValue> entry, TValue value)
    {
        TaskCompletionSource<TValue>? waiters;
        lock (_gate)
        {
            // Removal or clear may have installed a new generation while the factory ran.
            if (_entries.TryGetValue(entry.Key, out var current) && ReferenceEquals(current, entry))
            {
                if (_clock.GetUtcNow() - entry.Started >= AbsoluteExpiration)
                    _entries.TryRemove(entry.Key, out _);
                else
                {
                    _timer ??= StartSweep();
                    if (_count == Capacity)
                        Evict(_first!);

                    entry.Previous = _last;
                    if (_last == null)
                        _first = entry;
                    else
                        _last.Next = entry;
                    _last = entry;
                    _count++;
                    entry.Value = value;
                    entry.Ready = true;
                }
            }

            waiters = entry.Waiters;
            entry.Waiters = null;
        }

        waiters?.SetResult(value);
    }

    private void Fail(AbsoluteExpirationEntry<TKey, TValue> entry, Exception error)
    {
        lock (_gate)
        {
            if (_entries.TryGetValue(entry.Key, out var current) && ReferenceEquals(current, entry))
                _entries.TryRemove(entry.Key, out _);
        }

        if (error is OperationCanceledException canceled)
            entry.Waiters?.SetCanceled(canceled.CancellationToken);
        else
            entry.Waiters?.SetException(error);
    }

    // All changes to membership and completion order are serialized. Values stay immutable for racing readers.
    private void Evict(AbsoluteExpirationEntry<TKey, TValue> entry)
    {
        _entries.TryRemove(entry.Key, out _);
        Unlink(entry);
    }

    private void Unlink(AbsoluteExpirationEntry<TKey, TValue> entry)
    {
        if (entry.Previous == null)
            _first = entry.Next;
        else
            entry.Previous.Next = entry.Next;

        if (entry.Next == null)
            _last = entry.Previous;
        else
            entry.Next.Previous = entry.Previous;

        entry.Previous = entry.Next = null;
        _count--;
    }

    private ITimer StartSweep()
    {
        // Neither the callback nor a captured request context should root an abandoned cache.
        var weak = new WeakReference<AbsoluteExpirationSingletonKeyDictionary<TKey, TValue>>(this);
        using var flow = ExecutionContext.SuppressFlow();
        return _clock.CreateTimer(static state =>
        {
            if (((WeakReference<AbsoluteExpirationSingletonKeyDictionary<TKey, TValue>>)state!).TryGetTarget(out var cache))
                cache.Sweep();
        }, weak, _sweepInterval, Timeout.InfiniteTimeSpan);
    }

    private void Sweep()
    {
        lock (_gate)
        {
            if (_timer == null)
                return;

            DateTimeOffset now = _clock.GetUtcNow();
            // Async factories can finish out of order, so scan beyond the first live entry.
            for (var entry = _first; entry != null;)
            {
                var next = entry.Next;
                if (now - entry.Started >= AbsoluteExpiration)
                    Evict(entry);
                entry = next;
            }

            if (_first == null)
                StopSweep();
            else
                _timer.Change(_sweepInterval, Timeout.InfiniteTimeSpan);
        }
    }

    private void StopSweep()
    {
        _timer?.Dispose();
        _timer = null;
    }

    public bool RemoveSync(TKey key)
    {
        lock (_gate)
        {
            if (!_entries.TryRemove(key, out var entry))
                return false;

            if (entry.Ready)
                Unlink(entry);

            return true;
        }
    }

    public void ClearSync()
    {
        lock (_gate)
        {
            _entries.Clear();
            _first = _last = null;
            _count = 0;
            StopSweep();
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _disposed = true;
            ClearSync();
        }
    }
}
