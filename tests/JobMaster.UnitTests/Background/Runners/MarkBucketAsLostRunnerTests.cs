using JobMaster.Sdk.Models;
using JobMaster.Sdk.Runners;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Background.Runners.BucketLifeCycleControl;
using Moq;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// Unit tests for <see cref="MarkBucketAsLostRunner"/>.
/// Covers: lock contention path, skipping buckets owned by the current worker, skipping
/// buckets whose worker is still alive, marking buckets whose worker is dead, and marking
/// buckets that have no owning worker registered at all.
/// </summary>
public class MarkBucketAsLostRunnerTests
{
    private const string TestBucketId = "bucket-1";

    private static AgentWorkerRecord AliveWorker(string clusterId, string workerId, AgentConnectionIdRecord connectionIdRecord)
        => new()
        {
            ClusterId = clusterId,
            Id = workerId,
            LastHeartbeat = DateTime.UtcNow,
            AgentConnectionId = connectionIdRecord.IdValue,
        };

    private static AgentWorkerRecord DeadWorker(string clusterId, string workerId, AgentConnectionIdRecord connectionIdRecord)
        => new()
        {
            ClusterId = clusterId,
            Id = workerId,
            LastHeartbeat = DateTime.UtcNow.AddHours(-2),
            AgentConnectionId = connectionIdRecord.IdValue,
        };

    // ── OnTickAsync ────────────────────────────────────────────────────────────

    [Fact]
    public async Task OnTickAsync_WhenLockAlreadyHeld_ShouldReturnLocked()
    {
        var f = RunnerFixture.Create();
        f.Locker.BlockAllLocks = true;

        var runner = new MarkBucketAsLostRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Locked);
        f.WorkerClusterOps.Verify(
            x => x.MarkBucketAsLostAsync(It.IsAny<BucketRecord>()),
            Times.Never);
    }

    [Fact]
    public async Task OnTickAsync_WhenBucketOwnedByCurrentWorker_ShouldNotMarkItAsLost()
    {
        var f = RunnerFixture.Create();
        // Bucket is owned by the current worker — runner must skip it.
        var bucket = new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = TestBucketId,
            Status = BucketRecordStatus.Active,
            AgentWorkerId = f.WorkerId,
            AgentConnectionId = new AgentConnectionIdRecord(f.ClusterId, "fake-agent").IdValue,
        };
        f.Buckets.Buckets.Add(bucket);

        var runner = new MarkBucketAsLostRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.WorkerClusterOps.Verify(
            x => x.MarkBucketAsLostAsync(It.IsAny<BucketRecord>()),
            Times.Never);
    }

    [Fact]
    public async Task OnTickAsync_WhenBucketIsAlreadyLost_ShouldNotMarkItAgain()
    {
        var f = RunnerFixture.Create();
        f.Buckets.Buckets.Add(RunnerFixture.LostBucket(f.ClusterId, TestBucketId, "other-worker"));

        var runner = new MarkBucketAsLostRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.WorkerClusterOps.Verify(
            x => x.MarkBucketAsLostAsync(It.IsAny<BucketRecord>()),
            Times.Never);
    }

    [Fact]
    public async Task OnTickAsync_WhenBucketWorkerIsAlive_ShouldNotMarkBucketAsLost()
    {
        var f = RunnerFixture.Create();
        var connectionId = new AgentConnectionIdRecord(f.ClusterId, "fake-agent");
        var aliveWorker = AliveWorker(f.ClusterId, "other-worker", connectionId);
        f.AgentWorkers.Workers.Add(aliveWorker);

        var bucket = new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = TestBucketId,
            Status = BucketRecordStatus.Active,
            AgentWorkerId = aliveWorker.Id,
            AgentConnectionId = connectionId.IdValue,
        };
        f.Buckets.Buckets.Add(bucket);

        var runner = new MarkBucketAsLostRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.WorkerClusterOps.Verify(
            x => x.MarkBucketAsLostAsync(It.IsAny<BucketRecord>()),
            Times.Never);
    }

    [Fact]
    public async Task OnTickAsync_WhenBucketWorkerIsDead_ShouldMarkBucketAsLost()
    {
        var f = RunnerFixture.Create();
        var connectionId = new AgentConnectionIdRecord(f.ClusterId, "fake-agent");
        var deadWorker = DeadWorker(f.ClusterId, "dead-worker", connectionId);
        f.AgentWorkers.Workers.Add(deadWorker);

        var bucket = new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = TestBucketId,
            Status = BucketRecordStatus.Active,
            AgentWorkerId = deadWorker.Id,
            AgentConnectionId = connectionId.IdValue,
        };
        f.Buckets.Buckets.Add(bucket);

        f.WorkerClusterOps
            .Setup(x => x.MarkBucketAsLostAsync(It.IsAny<BucketRecord>()))
            .Returns(Task.CompletedTask);

        var runner = new MarkBucketAsLostRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.WorkerClusterOps.Verify(
            x => x.MarkBucketAsLostAsync(It.Is<BucketRecord>(b => b.Id == TestBucketId)),
            Times.Once);
    }

    [Fact]
    public async Task OnTickAsync_WhenBucketHasNoOwnerRegistered_ShouldMarkBucketAsLost()
    {
        var f = RunnerFixture.Create();
        // Bucket references a worker ID that is not in the workers list.
        var bucket = new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = TestBucketId,
            Status = BucketRecordStatus.Active,
            AgentWorkerId = "missing-worker",
            AgentConnectionId = new AgentConnectionIdRecord(f.ClusterId, "fake-agent").IdValue,
        };
        f.Buckets.Buckets.Add(bucket);

        f.WorkerClusterOps
            .Setup(x => x.MarkBucketAsLostAsync(It.IsAny<BucketRecord>()))
            .Returns(Task.CompletedTask);

        var runner = new MarkBucketAsLostRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.WorkerClusterOps.Verify(
            x => x.MarkBucketAsLostAsync(It.Is<BucketRecord>(b => b.Id == TestBucketId)),
            Times.Once);
    }

    [Fact]
    public async Task OnTickAsync_WhenBucketHasNullWorkerField_ShouldMarkBucketAsLost()
    {
        var f = RunnerFixture.Create();
        var bucket = new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = TestBucketId,
            Status = BucketRecordStatus.Active,
            AgentWorkerId = null,
            AgentConnectionId = new AgentConnectionIdRecord(f.ClusterId, "fake-agent").IdValue,
        };
        f.Buckets.Buckets.Add(bucket);

        f.WorkerClusterOps
            .Setup(x => x.MarkBucketAsLostAsync(It.IsAny<BucketRecord>()))
            .Returns(Task.CompletedTask);

        var runner = new MarkBucketAsLostRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.WorkerClusterOps.Verify(
            x => x.MarkBucketAsLostAsync(It.Is<BucketRecord>(b => b.Id == TestBucketId)),
            Times.Once);
    }
}
