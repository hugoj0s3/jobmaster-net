using JobMaster.Sdk;
using FluentAssertions;
using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Background.Runners.BucketLifeCycleControl;
using Moq;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// Unit tests for <see cref="AssignedLostBucketsRunner"/>.
/// Covers: skip when stop is requested, lock contention path, no-op when no lost buckets
/// exist, no-op when no alive workers match the bucket's connection, and successful
/// reassignment when an alive Full-mode worker is available for the bucket's connection.
/// </summary>
public class AssignedLostBucketsRunnerTests
{
    private static AgentWorkerRecord AliveFullWorker(string clusterId, string workerId, AgentConnectionIdRecord connectionIdRecord)
        => new()
        {
            ClusterId = clusterId,
            Id = workerId,
            LastHeartbeat = DateTime.UtcNow,
            AgentConnectionId = connectionIdRecord.IdValue,
            Mode = AgentWorkerRecordMode.Full,
        };

    private static AgentWorkerRecord AliveCoordinatorWorker(string clusterId, string workerId)
        => new()
        {
            ClusterId = clusterId,
            Id = workerId,
            LastHeartbeat = DateTime.UtcNow,
            AgentConnectionId = null, // Coordinators have no AgentConnectionId.
            Mode = AgentWorkerRecordMode.Coordinator,
        };

    // ── OnTickAsync ────────────────────────────────────────────────────────────

    [Fact]
    public async Task OnTickAsync_WhenStopRequested_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        f.Worker.SetupGet(x => x.GracefulStopRequested).Returns(true);

        var runner = new AssignedLostBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
    }

    [Fact]
    public async Task OnTickAsync_WhenLockAlreadyHeld_ShouldReturnLocked()
    {
        var f = RunnerFixture.Create();
        f.Locker.BlockAllLocks = true;

        var runner = new AssignedLostBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Locked);
    }

    [Fact]
    public async Task OnTickAsync_WhenNoLostBuckets_ShouldReturnSuccess()
    {
        var f = RunnerFixture.Create();
        // Only active buckets — nothing to reassign.
        f.Buckets.Buckets.Add(RunnerFixture.ActiveBucket(f.ClusterId, "bucket-1"));

        var runner = new AssignedLostBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Buckets.UpdatedBuckets.Should().BeEmpty();
    }

    [Fact]
    public async Task OnTickAsync_WhenNoAliveWorkersForConnection_ShouldNotReassignBucket()
    {
        var f = RunnerFixture.Create();
        var connectionId = new AgentConnectionIdRecord(f.ClusterId, "fake-agent");

        var lostBucket = new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = "lost-bucket",
            Status = BucketRecordStatus.Lost,
            AgentConnectionId = connectionId.IdValue,
            AgentWorkerId = "dead-worker",
        };
        f.Buckets.Buckets.Add(lostBucket);

        // No workers in the service → nothing to assign to.

        var runner = new AssignedLostBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Buckets.UpdatedBuckets.Should().BeEmpty();
    }

    [Theory]
    [InlineData(2, false)]  // a restart or deploy: still within the grace period → Warning
    [InlineData(15, true)]  // no worker came back → Critical
    public async Task OnTickAsync_WhenNoWorkerForConnection_LogsOncePerConnection_WarnThenCritical(int lostMinutesAgo, bool expectCritical)
    {
        var expected = expectCritical ? JobMasterLogLevel.Critical : JobMasterLogLevel.Warning;
        var f = RunnerFixture.Create();
        var connectionId = new AgentConnectionIdRecord(f.ClusterId, "fake-agent");

        foreach (var id in new[] { "lost-1", "lost-2" })
        {
            f.Buckets.Buckets.Add(new BucketRecord
            {
                ClusterId = f.ClusterId,
                Id = id,
                Status = BucketRecordStatus.Lost,
                AgentConnectionId = connectionId.IdValue,
                LastStatusChangeAt = DateTime.UtcNow.AddMinutes(-lostMinutesAgo),
            });
        }

        var runner = new AssignedLostBucketsRunner(f.Worker.Object);
        await runner.OnTickAsync(CancellationToken.None);

        f.Logger.Verify(x => x.Log(
            expected, It.Is<string>(m => m.Contains("fake-agent") && m.Contains("2 Lost bucket(s)")),
            It.IsAny<JobMasterLogCategory?>(), It.IsAny<string?>(), It.IsAny<Exception?>(),
            It.IsAny<string?>(), It.IsAny<string?>(), It.IsAny<int?>()), Times.Once);
        f.Logger.Verify(x => x.Log(
            It.Is<JobMasterLogLevel>(l => l != expected && l >= JobMasterLogLevel.Warning), It.IsAny<string>(),
            It.IsAny<JobMasterLogCategory?>(), It.IsAny<string?>(), It.IsAny<Exception?>(),
            It.IsAny<string?>(), It.IsAny<string?>(), It.IsAny<int?>()), Times.Never);
    }

    [Fact]
    public async Task OnTickAsync_WhenAliveWorkerExistsForConnection_ShouldReassignBucket()
    {
        var f = RunnerFixture.Create();
        var connectionId = new AgentConnectionIdRecord(f.ClusterId, "fake-agent");

        var lostBucket = new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = "lost-bucket",
            Status = BucketRecordStatus.Lost,
            AgentConnectionId = connectionId.IdValue,
            AgentWorkerId = "dead-worker",
            LastStatusChangeAt = DateTime.UtcNow.AddSeconds(-30),
        };
        f.Buckets.Buckets.Add(lostBucket);

        var aliveWorker = AliveFullWorker(f.ClusterId, "alive-worker", connectionId);
        f.AgentWorkers.Workers.Add(aliveWorker);

        var runner = new AssignedLostBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        // The bucket was updated (status changed to ReadyToDrain).
        f.Buckets.UpdatedBuckets.Should().ContainSingle(b => b.Id == "lost-bucket");
        f.Buckets.UpdatedBuckets[0].Status.Should().Be(BucketRecordStatus.ReadyToDrain);
    }

    [Fact]
    public async Task OnTickAsync_WhenAliveWorkersIncludeCoordinatorWithNoConnection_ShouldSkipItAndStillReassignToFullWorker()
    {
        var f = RunnerFixture.Create();
        var connectionId = new AgentConnectionIdRecord(f.ClusterId, "fake-agent");

        var lostBucket = new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = "lost-bucket",
            Status = BucketRecordStatus.Lost,
            AgentConnectionId = connectionId.IdValue,
            AgentWorkerId = "dead-worker",
            LastStatusChangeAt = DateTime.UtcNow.AddSeconds(-30),
        };
        f.Buckets.Buckets.Add(lostBucket);

        // A Coordinator (null AgentConnectionId) mixed in with a real candidate must not blow up
        // the connection-id comparison and must never be selected as the assignee.
        f.AgentWorkers.Workers.Add(AliveCoordinatorWorker(f.ClusterId, "coordinator-worker"));
        f.AgentWorkers.Workers.Add(AliveFullWorker(f.ClusterId, "alive-worker", connectionId));

        var runner = new AssignedLostBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Buckets.UpdatedBuckets.Should().ContainSingle(b => b.Id == "lost-bucket");
        f.Buckets.UpdatedBuckets[0].Status.Should().Be(BucketRecordStatus.ReadyToDrain);
        f.Buckets.UpdatedBuckets[0].AgentWorkerId.Should().Be("alive-worker");
    }

    [Fact]
    public async Task OnTickAsync_WhenTheOnlyAliveWorkerIsStopping_ShouldNotReassignBucket()
    {
        var f = RunnerFixture.Create();
        var connectionId = new AgentConnectionIdRecord(f.ClusterId, "fake-agent");
        f.Buckets.Buckets.Add(new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = "lost-bucket",
            Status = BucketRecordStatus.Lost,
            AgentConnectionId = connectionId.IdValue,
            AgentWorkerId = "dead-worker",
            LastStatusChangeAt = DateTime.UtcNow.AddSeconds(-30),
        });
        var stoppingWorker = AliveFullWorker(f.ClusterId, "stopping-worker", connectionId);
        stoppingWorker.StoppingSince = DateTime.UtcNow.AddSeconds(-5);
        stoppingWorker.StopGracePeriod = TimeSpan.FromMinutes(15);
        f.AgentWorkers.Workers.Add(stoppingWorker);

        var runner = new AssignedLostBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Buckets.UpdatedBuckets.Should().BeEmpty();
    }

    [Fact]
    public async Task OnTickAsync_WhenWorkerBelongsToDifferentConnection_ShouldNotReassignBucket()
    {
        var f = RunnerFixture.Create();
        var bucketConnection = new AgentConnectionIdRecord(f.ClusterId, "connection-A");
        var workerConnection = new AgentConnectionIdRecord(f.ClusterId, "connection-B");

        var lostBucket = new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = "lost-bucket",
            Status = BucketRecordStatus.Lost,
            AgentConnectionId = bucketConnection.IdValue,
            AgentWorkerId = "dead-worker",
        };
        f.Buckets.Buckets.Add(lostBucket);

        // Alive worker is on a different connection.
        f.AgentWorkers.Workers.Add(AliveFullWorker(f.ClusterId, "alive-worker", workerConnection));

        var runner = new AssignedLostBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Buckets.UpdatedBuckets.Should().BeEmpty();
    }

    [Fact]
    public async Task OnTickAsync_WhenLostBucketIsFallback_ShouldMarkReadyToDeleteWithoutSearchingForWorker()
    {
        var f = RunnerFixture.Create();
        var fallbackConnectionId = new AgentConnectionIdRecord(f.ClusterId, JobMasterConstants.MasterFallbackAgentConnName);

        var lostFallbackBucket = new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = "lost-fallback-bucket",
            Status = BucketRecordStatus.Lost,
            AgentConnectionId = fallbackConnectionId.IdValue,
            BucketType = BucketRecordType.Fallback,
            LastStatusChangeAt = DateTime.UtcNow.AddSeconds(-30),
        };
        f.Buckets.Buckets.Add(lostFallbackBucket);

        // No worker could ever match the reserved fallback connection — irrelevant here either way.

        var runner = new AssignedLostBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Buckets.UpdatedBuckets.Should().ContainSingle(b => b.Id == "lost-fallback-bucket");
        f.Buckets.UpdatedBuckets[0].Status.Should().Be(BucketRecordStatus.ReadyToDelete);
    }
}
