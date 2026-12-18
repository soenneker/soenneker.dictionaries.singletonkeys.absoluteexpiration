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
}
