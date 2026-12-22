using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Time.Testing;

namespace Soenneker.Dictionaries.SingletonKeys.AbsoluteExpiration.Tests;

public sealed class AbsoluteExpirationSingletonKeyDictionaryTests
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);

    [Test]
    public async Task ClearingOneReadyEntryAlsoInvalidatesPendingWork()
    {
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime,
            key => key == 1 ? ValueTask.FromResult(1) : new ValueTask<int>(release.Task));
        await cache.Get(1);
        ValueTask<int> pending = cache.Get(2);
        cache.ClearSync();
        release.SetResult(2);

        await Assert.That(await pending).IsEqualTo(2);
        await Assert.That(cache.TryGet(2, out _)).IsFalse();
        await Assert.That(cache.Count).IsEqualTo(0);
        await cache.Get(1);
        cache.ClearSync();
        await Assert.That(cache.TryGet(1, out _)).IsFalse();
    }

    [Test]
    public async Task EmptyOperationsAndDisposalPreserveKeyValidation()
    {
        var cache = new AbsoluteExpirationSingletonKeyDictionary<string, int>(Lifetime, static key => key.Length,
            comparer: StringComparer.OrdinalIgnoreCase);
        cache.ClearSync();
        await Assert.That(cache.TryGet("missing", out _)).IsFalse();
        await Assert.That(cache.RemoveSync("missing")).IsFalse();
        await Assert.That(() => cache.TryGet(null!, out _)).Throws<ArgumentNullException>();
        await Assert.That(() => cache.RemoveSync(null!)).Throws<ArgumentNullException>();
        await Assert.That(cache.GetSync("abc")).IsEqualTo(3);
        await Assert.That(cache.TryGet("ABC", out _)).IsTrue();
        cache.Dispose();
        await Assert.That(cache.TryGet("abc", out _)).IsFalse();
        await Assert.That(cache.RemoveSync("abc")).IsFalse();
        await Assert.That(cache.Count).IsEqualTo(0);
    }

    [Test]
    public async Task ReadsNeverExtendTheDeadline()
    {
        var clock = new FakeTimeProvider();
        int calls = 0;
        var cache = new AbsoluteExpirationSingletonKeyDictionary<string, int>(Lifetime, _ => ++calls, timeProvider: clock,
            comparer: StringComparer.OrdinalIgnoreCase);
        await Assert.That(cache.GetSync("A")).IsEqualTo(1);
        clock.Advance(Lifetime - TimeSpan.FromTicks(1));
        await Assert.That(await cache.Get("a")).IsEqualTo(1);
        clock.Advance(TimeSpan.FromTicks(1));
        await Assert.That(cache.TryGet("a", out _)).IsFalse();
        await Assert.That(cache.GetSync("A")).IsEqualTo(2);
    }

    [Test]
    public async Task SharesPendingWorkAndIsolatesCanceledWaiters()
    {
        int calls = 0;
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime, key =>
        {
            Interlocked.Increment(ref calls);
            return key == 1 ? new ValueTask<int>(release.Task) : ValueTask.FromResult(42);
        });
        using var cancellation = new CancellationTokenSource();
        Task<int> first = cache.Get(1, cancellation.Token).AsTask();
        var others = Enumerable.Range(0, 32).Select(_ => cache.Get(1).AsTask()).ToArray();
        cancellation.Cancel();
        await Assert.That(async () => await first).Throws<OperationCanceledException>();
        await Assert.That(cache.TryGet(1, out _)).IsFalse();
        await Assert.That(await cache.Get(2)).IsEqualTo(42);
        release.SetResult(12);
        await Assert.That((await Task.WhenAll(others)).All(value => value == 12)).IsTrue();
        await Assert.That(calls).IsEqualTo(2);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task InvalidationFencesOffPendingResults(bool clear)
    {
        int calls = 0;
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime, _ =>
            ++calls == 1 ? new ValueTask<int>(release.Task) : ValueTask.FromResult(2));
        ValueTask<int> first = cache.Get(1);
        if (clear)
            cache.ClearSync();
        else
            cache.RemoveSync(1);

        await Assert.That(await cache.Get(1)).IsEqualTo(2);
        release.SetResult(1);
        await Assert.That(await first).IsEqualTo(1);
        await Assert.That(await cache.Get(1)).IsEqualTo(2);
    }

    [Test]
    public async Task EvictsOnlyTheOldestCompletedValue()
    {
        var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime, key => key, capacity: 2);
        cache.GetSync(1);
        cache.GetSync(2);
        cache.GetSync(3);
        await Assert.That(cache.TryGet(1, out _)).IsFalse();
        await Assert.That(cache.TryGet(2, out _)).IsTrue();
        await Assert.That(cache.TryGet(3, out _)).IsTrue();
    }

    [Test]
    public async Task FailuresAndCanceledFactoriesCanRetry()
    {
        int calls = 0;
        var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime, _ => ++calls switch
        {
            1 => ValueTask.FromException<int>(new InvalidOperationException()),
            2 => ValueTask.FromCanceled<int>(new CancellationToken(true)),
            _ => ValueTask.FromResult(3)
        });
        await Assert.That(async () => await cache.Get(1)).Throws<InvalidOperationException>();
        await Assert.That(async () => await cache.Get(1)).Throws<OperationCanceledException>();
        await Assert.That(await cache.Get(1)).IsEqualTo(3);
    }

    [Test]
    public async Task DoesNotRetainResultsThatExpiredDuringInitialization()
    {
        var clock = new FakeTimeProvider();
        var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime, key =>
        {
            clock.Advance(Lifetime);
            return key;
        }, timeProvider: clock);
        cache.GetSync(1);
        await Assert.That(cache.TryGet(1, out _)).IsFalse();
    }

    [Test]
    public async Task RejectsInvalidLimits()
    {
        await Assert.That(() => new AbsoluteExpirationSingletonKeyDictionary<int, int>(TimeSpan.Zero, key => key))
                    .Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime, key => key, capacity: 0))
                    .Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    public async Task SweepReclaimsUntouchedValuesAndRestartsWhenNeeded()
    {
        var clock = new FakeTimeProvider();
        using var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime, key => key, timeProvider: clock);
        cache.GetSync(1);
        clock.Advance(TimeSpan.FromMinutes(1));
        cache.GetSync(2);
        clock.Advance(TimeSpan.FromMinutes(4));
        await Assert.That(cache.Count).IsEqualTo(1);
        await Assert.That(cache.TryGet(2, out _)).IsTrue();
        clock.Advance(Lifetime);
        await Assert.That(cache.Count).IsEqualTo(0);
        cache.GetSync(3);
        clock.Advance(Lifetime);
        await Assert.That(cache.Count).IsEqualTo(0);
    }

    [Test]
    public async Task SweepHandlesOutOfOrderCompletions()
    {
        var clock = new FakeTimeProvider();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime,
            key => key == 1 ? new ValueTask<int>(release.Task) : ValueTask.FromResult(key), timeProvider: clock);
        await cache.Get(0);
        var pending = cache.Get(1);
        clock.Advance(TimeSpan.FromMinutes(1));
        await cache.Get(2);
        release.SetResult(1);
        await pending;
        clock.Advance(TimeSpan.FromMinutes(4));
        await Assert.That(cache.Count).IsEqualTo(1);
        await Assert.That(cache.TryGet(2, out _)).IsTrue();
    }

    [Test]
    public async Task ConcurrentReadersInitializeOncePerExpiration()
    {
        var clock = new FakeTimeProvider();
        int calls = 0;
        using var cache = new AbsoluteExpirationSingletonKeyDictionary<int, object>(Lifetime, _ =>
        {
            Interlocked.Increment(ref calls);
            Thread.SpinWait(10000);
            return new object();
        }, timeProvider: clock);
        for (int i = 1; i <= 12; i++)
        {
            object[] values = await Task.WhenAll(Enumerable.Range(0, 32).Select(_ => Task.Run(() => cache.GetSync(1))));
            await Assert.That(values.All(value => ReferenceEquals(value, values[0]))).IsTrue();
            await Assert.That(calls).IsEqualTo(i);
            clock.Advance(Lifetime);
        }
    }

    [Test]
    public async Task SynchronousFactorySharesFailuresWithAsyncWaiters()
    {
        using var started = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        int calls = 0;
        using var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime, key =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                started.Set();
                if (!release.Wait(TimeSpan.FromSeconds(10)))
                    throw new TimeoutException();
                throw new InvalidOperationException();
            }

            return key;
        });

        Task<int> first = Task.Run(() => cache.GetSync(1));
        if (!started.Wait(TimeSpan.FromSeconds(10)))
            throw new TimeoutException();
        var waiter = cache.Get(1);
        release.Set();
        await Assert.That(async () => await first).Throws<InvalidOperationException>();
        await Assert.That(async () => await waiter).Throws<InvalidOperationException>();
        await Assert.That(cache.GetSync(1)).IsEqualTo(1);
        await Assert.That(calls).IsEqualTo(2);
    }

    [Test]
    public async Task DisposalCannotBeUndoneByPendingFactory()
    {
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime, _ => new ValueTask<int>(release.Task));
        var pending = cache.Get(1);
        cache.Dispose();
        release.SetResult(1);
        await Assert.That(await pending).IsEqualTo(1);
        await Assert.That(cache.Count).IsEqualTo(0);
        await Assert.That(async () => await cache.Get(1)).Throws<ObjectDisposedException>();
    }

    [Test]
    public async Task ConcurrentReadsExpirationAndInvalidationPreserveCapacityAndValues()
    {
        var clock = new FakeTimeProvider();
        using var cache = new AbsoluteExpirationSingletonKeyDictionary<int, (int Key, long Check)>(
            TimeSpan.FromSeconds(1), key => (key, ~((long)key)), capacity: 8, timeProvider: clock);
        var workers = Enumerable.Range(0, 8).Select(worker => Task.Run(() =>
        {
            var random = new Random(worker);
            for (int i = 0; i < 5000; i++)
            {
                int key = random.Next(16);
                if (worker == 0 && i % 100 == 0)
                    clock.Advance(TimeSpan.FromSeconds(1));
                else if (i % 211 == 0)
                    cache.ClearSync();
                else if (i % 17 == 0)
                    cache.RemoveSync(key);
                else if (cache.GetSync(key) != (key, ~((long)key)))
                    throw new InvalidOperationException("Incorrect value for key.");

                if (cache.Count is < 0 or > 8)
                    throw new InvalidOperationException("Capacity invariant violated.");
            }
        }));
        await Task.WhenAll(workers).WaitAsync(TimeSpan.FromSeconds(20));
        cache.ClearSync();
        for (int i = 0; i < 16; i++)
            cache.GetSync(i);
        await Assert.That(cache.Count).IsEqualTo(8);
        await Assert.That(cache.TryGet(7, out _)).IsFalse();
        await Assert.That(cache.TryGet(8, out _)).IsTrue();
    }

    [Test]
    public async Task RemovingAnotherPendingKeyPreservesTheCurrentFactory()
    {
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(Lifetime, _ => new ValueTask<int>(release.Task));
        var first = cache.Get(1);
        var second = cache.Get(2);

        cache.RemoveSync(1);
        release.SetResult(42);
        await first;
        await second;

        await Assert.That(cache.TryGet(1, out _)).IsFalse();
        await Assert.That(cache.TryGet(2, out int value)).IsTrue();
        await Assert.That(value).IsEqualTo(42);
        await Assert.That(cache.Count).IsEqualTo(1);
    }

    [Test]
    public async Task SynchronousFactoryCannotRestoreItsOwnRemovedEntry()
    {
        AbsoluteExpirationSingletonKeyDictionary<string, int>? cache = null;
        using var owner = cache = new AbsoluteExpirationSingletonKeyDictionary<string, int>(Lifetime, key =>
        {
            cache!.RemoveSync(key);
            return 42;
        });

        await Assert.That(owner.GetSync("removed")).IsEqualTo(42);
        await Assert.That(owner.Count).IsEqualTo(0);
        await Assert.That(owner.TryGet("removed", out _)).IsFalse();
    }

    [Test]
    public async Task SubsecondExpirationWorksIndependentlyOfTheSweep()
    {
        var clock = new FakeTimeProvider();
        int calls = 0;
        using var cache = new AbsoluteExpirationSingletonKeyDictionary<int, int>(TimeSpan.FromTicks(2), _ => ++calls,
            capacity: 1, timeProvider: clock);
        await Assert.That(cache.GetSync(1)).IsEqualTo(1);
        clock.Advance(TimeSpan.FromTicks(1));
        await Assert.That(await cache.Get(1)).IsEqualTo(1);
        clock.Advance(TimeSpan.FromTicks(1));
        await Assert.That(cache.TryGet(1, out _)).IsFalse();
        await Assert.That(cache.GetSync(1)).IsEqualTo(2);
        await Assert.That(cache.Count).IsEqualTo(1);
    }
}
