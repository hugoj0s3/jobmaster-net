using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Cancellation;
using System.Reflection;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.Runners.JobAndRecurringScheduleLifeCycleControl;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// Unit tests for <see cref="AssignJobsToBucketsRunner"/>.
/// Covers: skip when stop is requested, skip when the cluster is not in Active mode,
/// lock contention path, skip when no OnMaster jobs are present, and successful assignment
/// when both an OnMaster job and an available bucket exist.
/// </summary>
public class AssignJobsToBucketsRunnerTests
{
    private static ClusterConfigurationRecord ActiveClusterConfig()
        => ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel("test") { ClusterMode = ClusterMode.Active });

    private static JobRecord OnMasterJob()
        => new()
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = JobRecordStatus.OnMaster,
            NextPlanExecutionAt = DateTime.UtcNow,
        };

    // ── OnTickAsync ────────────────────────────────────────────────────────────

    [Fact]
    public async Task OnTickAsync_WhenStopRequested_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        f.Worker.SetupGet(x => x.GracefulStopRequested).Returns(true);
        f.ClusterConfig.Config = ActiveClusterConfig();

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
    }

    [Fact]
    public async Task OnTickAsync_WhenClusterModeIsNotActive_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel("test") { ClusterMode = ClusterMode.Migrating });

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
    }

    [Fact]
    public async Task OnTickAsync_WhenClusterConfigIsNull_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = null;

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
    }

    [Fact]
    public async Task OnTickAsync_WhenLockAlreadyHeld_ShouldReturnLocked()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ActiveClusterConfig();
        f.Locker.BlockAllLocks = true;
        // Add a job so the count > 0 and runner proceeds to the lock step.
        f.JobsService.Jobs.Add(OnMasterJob());

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Locked);
    }

    [Fact]
    public async Task OnTickAsync_WhenNoOnMasterJobs_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ActiveClusterConfig();
        // No jobs — AcquireAndFetchAsync returns empty.

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
    }

    [Fact]
    public async Task OnTickAsync_WhenJobExistsAndBucketAvailable_ShouldAssignJobAndReturnSuccess()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ActiveClusterConfig();

        var job = OnMasterJob();
        f.JobsService.Jobs.Add(job);

        // Provide an active bucket for SelectBucketAsync to return.
        f.Buckets.Buckets.Add(RunnerFixture.ActiveBucket(f.ClusterId, "target-bucket", f.WorkerId));

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        // The job should have been bulk-updated (i.e. assigned to a bucket).
        f.JobsService.Jobs.Should().Contain(j => j.Id == job.Id && j.BucketId == "target-bucket");
    }

    // ── Fallback bucket ───────────────────────────────────────────────────────

    [Fact]
    public async Task HandleJobFallbackAssignmentAsync_WhenThresholdElapsed_ReturnsFallbackBucketOnReservedConnectionAndAssignsJobToIt()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ActiveClusterConfig();

        // Keep the fallback PollingJobsExecutionRunner's background loop inert.
        var engine = new Mock<IJobsExecutionEngine>(MockBehavior.Loose);
        engine.Setup(x => x.PulseAsync()).Returns(Task.CompletedTask);
        engine.Setup(x => x.CountOnBoardingAvailability()).Returns(0);
        f.Worker.Setup(x => x.GetOrCreateEngine(It.IsAny<StopControl>(), It.IsAny<JobRecordPriority>(), It.IsAny<string>())).Returns(engine.Object);

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);
        var job = OnMasterJob();

        // Seed the "first failure seen" clock so the fallback threshold is already elapsed —
        // mirrors what OnTickAsync would build up over repeated ticks without a real bucket.
        var firstFailureField = typeof(AssignJobsToBucketsRunner)
            .GetField("bucketAssignFirstFailure", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var bucketAssignFirstFailure = (Dictionary<string, DateTime>)firstFailureField.GetValue(runner)!;
        bucketAssignFirstFailure[$"{f.ClusterId}_{job.WorkerLane}_{job.Priority}"] = DateTime.UtcNow.AddMinutes(-10);

        var handleFallbackMethod = typeof(AssignJobsToBucketsRunner)
            .GetMethod("HandleJobFallbackAssignmentAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;

        try
        {
            // Assigns the fallback bucket in-memory and returns it -- it no longer persists or
            // dispatches the job itself; that now flows through the runner's normal bulk-update
            // and dispatch steps, same as any other bucket assignment.
            var resultTask = (Task<BucketRecord?>)handleFallbackMethod.Invoke(runner, new object[] { job, new List<Guid>() })!;
            var returnedBucket = await resultTask;

            var fallbackBucket = f.Buckets.Buckets.Should().ContainSingle(b => b.BucketType == BucketRecordType.Fallback)
                .Subject;
            fallbackBucket.GetAgentConnectionId().Name.Should().Be(JobMasterConstants.MasterFallbackAgentConnName);
            fallbackBucket.GetAgentConnectionId().ClusterId.Should().Be(f.ClusterId);
            fallbackBucket.Priority.Should().Be(JobRecordPriority.Critical);

            returnedBucket.Should().NotBeNull();
            returnedBucket!.Id.Should().Be(fallbackBucket.Id);
            job.Status.Should().Be(JobRecordStatus.InBucket);
            job.BucketId.Should().Be(fallbackBucket.Id);
        }
        finally
        {
            // Stop the internally-spawned fallback runner so it doesn't keep polling in the background.
            var fallBackRunnerField = typeof(AssignJobsToBucketsRunner)
                .GetField("fallBackRunner", BindingFlags.NonPublic | BindingFlags.Instance)!;
            if (fallBackRunnerField.GetValue(runner) is IJobMasterRunner fallBackRunner)
            {
                await f.Worker.Object.StopRunnerAsync(fallBackRunner);
            }
        }
    }

    [Fact]
    public async Task HandleJobFallbackAssignmentAsync_WhenCriticalIsDisabled_FallsBackToHighPriority()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ActiveClusterConfig();
        f.Worker.Object.ClusterConnConfig.CastToEngineConfig().SetDisabledPriorities(new HashSet<JobPriority> { JobPriority.Critical });

        var engine = new Mock<IJobsExecutionEngine>(MockBehavior.Loose);
        engine.Setup(x => x.PulseAsync()).Returns(Task.CompletedTask);
        engine.Setup(x => x.CountOnBoardingAvailability()).Returns(0);
        f.Worker.Setup(x => x.GetOrCreateEngine(It.IsAny<StopControl>(), It.IsAny<JobRecordPriority>(), It.IsAny<string>())).Returns(engine.Object);

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);
        var job = OnMasterJob();

        var firstFailureField = typeof(AssignJobsToBucketsRunner)
            .GetField("bucketAssignFirstFailure", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var bucketAssignFirstFailure = (Dictionary<string, DateTime>)firstFailureField.GetValue(runner)!;
        bucketAssignFirstFailure[$"{f.ClusterId}_{job.WorkerLane}_{job.Priority}"] = DateTime.UtcNow.AddMinutes(-10);

        var handleFallbackMethod = typeof(AssignJobsToBucketsRunner)
            .GetMethod("HandleJobFallbackAssignmentAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;

        try
        {
            await (Task)handleFallbackMethod.Invoke(runner, new object[] { job, new List<Guid>() })!;

            f.Buckets.Buckets.Should().ContainSingle(b => b.BucketType == BucketRecordType.Fallback)
                .Subject.Priority.Should().Be(JobRecordPriority.High);
        }
        finally
        {
            var fallBackRunnerField = typeof(AssignJobsToBucketsRunner)
                .GetField("fallBackRunner", BindingFlags.NonPublic | BindingFlags.Instance)!;
            if (fallBackRunnerField.GetValue(runner) is IJobMasterRunner fallBackRunner)
            {
                await f.Worker.Object.StopRunnerAsync(fallBackRunner);
            }
        }
    }

    [Fact]
    public async Task HandleJobFallbackAssignmentAsync_WhenCriticalAndHighAreDisabled_FallsBackToMediumPriority()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ActiveClusterConfig();
        f.Worker.Object.ClusterConnConfig.CastToEngineConfig().SetDisabledPriorities(new HashSet<JobPriority>
        {
            JobPriority.Critical,
            JobPriority.High,
        });

        var engine = new Mock<IJobsExecutionEngine>(MockBehavior.Loose);
        engine.Setup(x => x.PulseAsync()).Returns(Task.CompletedTask);
        engine.Setup(x => x.CountOnBoardingAvailability()).Returns(0);
        f.Worker.Setup(x => x.GetOrCreateEngine(It.IsAny<StopControl>(), It.IsAny<JobRecordPriority>(), It.IsAny<string>())).Returns(engine.Object);

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);
        var job = OnMasterJob();

        var firstFailureField = typeof(AssignJobsToBucketsRunner)
            .GetField("bucketAssignFirstFailure", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var bucketAssignFirstFailure = (Dictionary<string, DateTime>)firstFailureField.GetValue(runner)!;
        bucketAssignFirstFailure[$"{f.ClusterId}_{job.WorkerLane}_{job.Priority}"] = DateTime.UtcNow.AddMinutes(-10);

        var handleFallbackMethod = typeof(AssignJobsToBucketsRunner)
            .GetMethod("HandleJobFallbackAssignmentAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;

        try
        {
            await (Task)handleFallbackMethod.Invoke(runner, new object[] { job, new List<Guid>() })!;

            f.Buckets.Buckets.Should().ContainSingle(b => b.BucketType == BucketRecordType.Fallback)
                .Subject.Priority.Should().Be(JobRecordPriority.Medium);
        }
        finally
        {
            var fallBackRunnerField = typeof(AssignJobsToBucketsRunner)
                .GetField("fallBackRunner", BindingFlags.NonPublic | BindingFlags.Instance)!;
            if (fallBackRunnerField.GetValue(runner) is IJobMasterRunner fallBackRunner)
            {
                await f.Worker.Object.StopRunnerAsync(fallBackRunner);
            }
        }
    }

    [Fact]
    public async Task OnTickAsync_WhenNoBucketAvailableAndFallbackThresholdElapsed_ShouldAssignAndDispatchViaFallbackBucket()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ActiveClusterConfig();

        var engine = new Mock<IJobsExecutionEngine>(MockBehavior.Loose);
        engine.Setup(x => x.PulseAsync()).Returns(Task.CompletedTask);
        engine.Setup(x => x.CountOnBoardingAvailability()).Returns(0);
        f.Worker.Setup(x => x.GetOrCreateEngine(It.IsAny<StopControl>(), It.IsAny<JobRecordPriority>(), It.IsAny<string>())).Returns(engine.Object);

        var job = OnMasterJob();
        f.JobsService.Jobs.Add(job);
        // No buckets registered -- SelectBucketAsync returns null, forcing the fallback path.

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);

        // Seed the "first failure seen" clock so the fallback threshold is already elapsed —
        // mirrors what OnTickAsync would build up over repeated ticks without a real bucket.
        var firstFailureField = typeof(AssignJobsToBucketsRunner)
            .GetField("bucketAssignFirstFailure", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var bucketAssignFirstFailure = (Dictionary<string, DateTime>)firstFailureField.GetValue(runner)!;
        bucketAssignFirstFailure[$"{f.ClusterId}_{job.WorkerLane}_{job.Priority}"] = DateTime.UtcNow.AddMinutes(-10);

        try
        {
            var result = await runner.OnTickAsync(CancellationToken.None);

            result.Status.Should().Be(TickResultStatus.Success);

            var fallbackBucket = f.Buckets.Buckets.Should().ContainSingle(b => b.BucketType == BucketRecordType.Fallback)
                .Subject;

            // Went through the normal bulk-update step, same as any other bucket assignment.
            var updatedJob = f.JobsService.Jobs.Should().ContainSingle(j => j.Id == job.Id).Subject;
            updatedJob.Status.Should().Be(JobRecordStatus.InBucket);
            updatedJob.BucketId.Should().Be(fallbackBucket.Id);

            // Went through the normal bulk dispatch step -- no separate single-job dispatch call.
            f.WorkerClusterOps.Verify(
                x => x.BulkDispatchJobsToBucketAsync(It.Is<BucketRecord>(b => b.Id == fallbackBucket.Id),
                    It.Is<IList<JobRecord>>(jobs => jobs.Any(j => j.Id == job.Id))),
                Times.Once);
        }
        finally
        {
            var fallBackRunnerField = typeof(AssignJobsToBucketsRunner)
                .GetField("fallBackRunner", BindingFlags.NonPublic | BindingFlags.Instance)!;
            if (fallBackRunnerField.GetValue(runner) is IJobMasterRunner fallBackRunner)
            {
                await f.Worker.Object.StopRunnerAsync(fallBackRunner);
            }
        }
    }

    [Fact]
    public async Task OnTickAsync_WhenFallbackBucketExists_HeartbeatsItsReservedConnection()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ActiveClusterConfig();

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);
        var fallbackConnectionId = new AgentConnectionIdRecord(f.ClusterId, JobMasterConstants.MasterFallbackAgentConnName);
        var fallbackBucketField = typeof(AssignJobsToBucketsRunner)
            .GetField("fallbackBucket", BindingFlags.NonPublic | BindingFlags.Instance)!;
        fallbackBucketField.SetValue(runner, new BucketRecord
        {
            ClusterId = f.ClusterId,
            Id = "fallback-bucket",
            AgentConnectionId = fallbackConnectionId.IdValue,
            BucketType = BucketRecordType.Fallback
        });

        await runner.OnTickAsync(CancellationToken.None);

        f.HeartbeatService.HeartbeatCalls.Should().Contain(
            (ResourceHeartbeatType.AgentConnection, fallbackConnectionId.IdValue));
    }

    [Fact]
    public async Task OnTickAsync_WhenNoFallbackBucketExists_DoesNotHeartbeatFallbackConnection()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ActiveClusterConfig();

        var runner = new AssignJobsToBucketsRunner(f.Worker.Object);

        await runner.OnTickAsync(CancellationToken.None);

        f.HeartbeatService.HeartbeatCalls.Should().BeEmpty();
    }
}
