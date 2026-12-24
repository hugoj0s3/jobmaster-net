using FluentAssertions;
using JobMaster.Engine.Cache;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Services;
using Moq;

namespace JobMaster.UnitTests.Engine.Cache;

public class SentinelRefreshedSnapshotTests
{
    // A call waiting for the lock reuses a load that started after it, and only that one: of three calls arriving
    // during a load, the first waiter loads again (the running load started before it) and the second reuses that.
    [Fact]
    public async Task QueryFreshAsync_CallsArrivingDuringALoad_ShareTheNextLoad()
    {
        var loads = 0;
        var firstLoadStarted = NewSignal();
        var gate = NewSignal();
        using var snapshot = NewSnapshot(async () =>
        {
            Interlocked.Increment(ref loads);
            firstLoadStarted.TrySetResult(true);
            await gate.Task;
            return new List<Item> { new("a") };
        });

        var first = snapshot.QueryFreshAsync();
        await Within(firstLoadStarted.Task);
        var second = snapshot.QueryFreshAsync();
        var third = snapshot.QueryFreshAsync();
        gate.SetResult(true);

        var results = await Within(Task.WhenAll(first, second, third));

        loads.Should().Be(2);
        results.Should().AllSatisfy(r => r.ToList().Should().ContainSingle(x => x.Name == "a"));
    }

    // A failed load is never reused. The second call loads (the running load started before it) and fails; the third
    // call, which that load started after, must load again instead of taking the list the first call loaded.
    [Fact]
    public async Task QueryFreshAsync_AfterAFailedLoad_TheNextWaitingCallLoadsAgain()
    {
        var loads = 0;
        var firstLoadStarted = NewSignal();
        var gate = NewSignal();
        using var snapshot = NewSnapshot(async () =>
        {
            switch (Interlocked.Increment(ref loads))
            {
                case 1:
                    firstLoadStarted.TrySetResult(true);
                    await gate.Task;
                    return new List<Item> { new("first") };
                case 2:
                    throw new InvalidOperationException("database down");
                default:
                    return new List<Item> { new("third") };
            }
        });

        var first = snapshot.QueryFreshAsync();
        await Within(firstLoadStarted.Task);
        var second = snapshot.QueryFreshAsync();
        var third = snapshot.QueryFreshAsync();
        gate.SetResult(true);

        (await Within(first)).ToList().Should().ContainSingle(x => x.Name == "first");
        await Within(second).Invoking(t => t).Should().ThrowAsync<InvalidOperationException>();
        (await Within(third)).ToList().Should().ContainSingle(x => x.Name == "third");
        loads.Should().Be(3);
    }

    // The loop keeps going after a failed load, and readers keep the last list that loaded.
    [Fact]
    public async Task Loop_WhenALoadFails_KeepsThePreviousList_AndTriesAgain()
    {
        var loads = 0;
        var sentinel = new Mock<IMasterChangesSentinelService>();
        sentinel.Setup(x => x.HasChangesAfter(It.IsAny<string>(), It.IsAny<DateTime>(), It.IsAny<TimeSpan?>()))
            .Returns(true);
        using var snapshot = NewSnapshot(() =>
        {
            if (Interlocked.Increment(ref loads) == 1)
            {
                return Task.FromResult(new List<Item> { new("a") });
            }

            throw new InvalidOperationException("database down");
        }, sentinel, checkInterval: TimeSpan.FromMilliseconds(20));

        snapshot.Query().ToList().Should().ContainSingle(x => x.Name == "a");

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (Volatile.Read(ref loads) < 3 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20);
        }

        loads.Should().BeGreaterThanOrEqualTo(3);
        snapshot.Query().ToList().Should().ContainSingle(x => x.Name == "a");
    }

    private static SentinelRefreshedSnapshot<Item> NewSnapshot(
        Func<Task<List<Item>>> load,
        Mock<IMasterChangesSentinelService>? sentinel = null,
        TimeSpan? checkInterval = null)
    {
        var factory = new SentinelRefreshedSnapshotFactory(
            new JobMasterInMemoryCache(),
            (sentinel ?? new Mock<IMasterChangesSentinelService>()).Object,
            Mock.Of<IJobMasterLogWriter>());

        // The cache is shared by the whole process: a key per test.
        return factory.Create(
            cacheKey: $"test:{Guid.NewGuid():N}",
            sentinelKey: "test-sentinel",
            load: load,
            checkInterval: checkInterval ?? TimeSpan.FromHours(1),
            maxAge: TimeSpan.FromHours(1));
    }

    // A broken snapshot can leave a call waiting forever: fail the test instead of hanging the run.
    private static async Task<T> Within<T>(Task<T> task)
    {
        if (await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(10))) != task)
        {
            throw new TimeoutException("The snapshot call didn't finish within 10 s.");
        }

        return await task;
    }

    private static TaskCompletionSource<bool> NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class Item : IJobMasterCloneable<Item>
    {
        public Item(string name)
        {
            Name = name;
        }

        public string Name { get; }

        public Item Clone() => new(Name);
    }
}
