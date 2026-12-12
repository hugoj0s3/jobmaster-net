using JobMaster.Sdk.Utils;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Background.SavePendingJobs;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// <see cref="JobSavePendingOperation"/>'s single-job path (the NATS save runner): where a job goes, and "saved"
/// meaning on master -- a job already on master (e.g. ConfirmOnMasterAsync or a receipt cancel inserted it first)
/// counts as saved and is never dispatched again.
/// </summary>
public class JobSavePendingOperationTests
{
    private const string BucketId = "bucket-1";
    private const string OtherBucketId = "bucket-2";

    [Fact]
    public async Task AssignAsync_WhenPastTheCutOff_HoldsItOnMaster()
    {
        var f = RunnerFixture.Create();
        f.Buckets.Buckets.Add(RunnerFixture.ActiveBucket(f.ClusterId, BucketId));
        var job = PendingSaveJob(f.ClusterId, DateTime.UtcNow.AddHours(1));

        var target = await Sut(f).AssignAsync(currentRunnerBucket: null, job, DateTime.UtcNow.AddMinutes(1));

        target.Should().BeNull();
        job.Status.Should().Be(JobRecordStatus.OnMaster);
    }

    [Fact]
    public async Task AssignAsync_WhenDueNowAndNoLocalEngine_AssignsItToTheSelectedBucket()
    {
        var f = RunnerFixture.Create();
        var current = RunnerFixture.ActiveBucket(f.ClusterId, BucketId);
        f.Buckets.Buckets.Add(RunnerFixture.ActiveBucket(f.ClusterId, OtherBucketId)); // what SelectBucketAsync picks
        f.Buckets.Buckets.Add(current);
        var job = PendingSaveJob(f.ClusterId, DateTime.UtcNow);

        var target = await Sut(f).AssignAsync(current, job, DateTime.UtcNow.AddMinutes(1));

        target!.Id.Should().Be(OtherBucketId);
        job.Status.Should().Be(JobRecordStatus.InBucket);
        job.BucketId.Should().Be(OtherBucketId);
    }

    [Fact]
    public async Task AssignAsync_WhenOnboardingAndTheLocalEngineHasRoom_PrefersTheCurrentBucket()
    {
        // Starts from memory: no processing message to write and pull.
        var f = RunnerFixture.Create();
        var current = RunnerFixture.ActiveBucket(f.ClusterId, BucketId);
        f.Buckets.Buckets.Add(RunnerFixture.ActiveBucket(f.ClusterId, OtherBucketId));
        f.Buckets.Buckets.Add(current);
        var engine = new Mock<IJobsExecutionEngine>();
        engine.Setup(x => x.HasOnBoardingAvailability()).Returns(true);
        f.Worker.Setup(x => x.GetEngine(BucketId)).Returns(engine.Object);
        var job = PendingSaveJob(f.ClusterId, DateTime.UtcNow);

        var target = await Sut(f).AssignAsync(current, job, DateTime.UtcNow.AddMinutes(1));

        target!.Id.Should().Be(BucketId);
        job.BucketId.Should().Be(BucketId);
    }

    [Fact]
    public async Task SaveAndDispatchAsync_WhenInsertedIntoABucket_DispatchesIt()
    {
        var f = RunnerFixture.Create();
        var bucket = RunnerFixture.ActiveBucket(f.ClusterId, BucketId);
        var job = PendingSaveJob(f.ClusterId, DateTime.UtcNow);
        job.AssignToBucket(bucket);

        (await Sut(f).SaveAndDispatchAsync(job, bucket)).Should().BeTrue();

        f.JobsService.Jobs.Should().ContainSingle(j => j.Id == job.Id);
        f.WorkerClusterOps.Verify(x => x.BulkDispatchJobsToBucketAsync(
            It.IsAny<IJobMasterBackgroundAgentWorker>(), bucket, It.Is<IList<JobRecord>>(l => l.Single().Id == job.Id)), Times.Once);
    }

    [Fact]
    public async Task SaveAndDispatchAsync_WhenAlreadyOnMaster_IsSaved_WithoutDispatching()
    {
        var f = RunnerFixture.Create();
        var bucket = RunnerFixture.ActiveBucket(f.ClusterId, BucketId);
        var job = PendingSaveJob(f.ClusterId, DateTime.UtcNow);
        job.AssignToBucket(bucket);
        f.JobsService.Jobs.Add(new JobRecord(f.ClusterId) { Id = job.Id, Status = JobRecordStatus.Cancelled });

        (await Sut(f).SaveAndDispatchAsync(job, bucket)).Should().BeTrue();

        f.WorkerClusterOps.Verify(x => x.BulkDispatchJobsToBucketAsync(
            It.IsAny<IJobMasterBackgroundAgentWorker>(), It.IsAny<BucketModel>(), It.IsAny<IList<JobRecord>>()), Times.Never);
    }

    [Fact]
    public async Task SaveAndDispatchAsync_WhenNotConfirmedOnMaster_IsNotSaved()
    {
        var f = RunnerFixture.Create();
        var job = PendingSaveJob(f.ClusterId, DateTime.UtcNow.AddHours(1));
        job.MarkAsHeldOnMaster();
        f.JobsService.UnknownOnInsert.Add(job.Id);

        (await Sut(f).SaveAndDispatchAsync(job, targetBucket: null)).Should().BeFalse();
    }

    [Fact]
    public async Task HoldDrainedJobsOnMasterAsync_OnlyMovesBackJobsUnchangedOnMaster()
    {
        // A drained message can be stale: its job may have been taken back by its deadline and given to another bucket.
        // So the hold must be the version-checked update (never the by-id one), and a job it didn't update is left.
        var f = RunnerFixture.Create();
        var unchanged = InBucketJob(f.ClusterId);
        var changedOnMaster = InBucketJob(f.ClusterId);
        f.WorkerClusterOps
            .Setup(x => x.ExecWithRetryAsync(It.IsAny<Func<IWorkerClusterOperations, Task<IList<JobRecord>>>>(), It.IsAny<int>(), It.IsAny<int>()))
            .Returns<Func<IWorkerClusterOperations, Task<IList<JobRecord>>>, int, int>((func, _, _) => func(f.WorkerClusterOps.Object));
        f.WorkerClusterOps
            .Setup(x => x.BulkUpdateAsync(It.IsAny<IList<JobRecord>>()))
            .ReturnsAsync(new List<JobRecord> { unchanged });

        (await Sut(f).HoldDrainedJobsOnMasterAsync(new List<JobRecord> { unchanged, changedOnMaster })).Should().BeTrue();

        f.WorkerClusterOps.Verify(x => x.BulkUpdateAsync(It.Is<IList<JobRecord>>(l =>
            l.Count == 2 && l.All(j => j.Status == JobRecordStatus.OnMaster && j.BucketId == null))), Times.Once);
        f.WorkerClusterOps.Verify(x => x.BulkUpdateAsync(It.IsAny<BulkJobUpdateRequest>()), Times.Never);
        f.Logger.Verify(x => x.Log(JobMasterLogLevel.Warning, It.IsAny<string>(), It.IsAny<JobMasterLogCategory?>(),
            changedOnMaster.Id.ToString("N"), It.IsAny<Exception?>(), It.IsAny<string?>(), It.IsAny<string?>(), It.IsAny<int?>()), Times.Once);
        f.Logger.Verify(x => x.Log(JobMasterLogLevel.Warning, It.IsAny<string>(), It.IsAny<JobMasterLogCategory?>(),
            unchanged.Id.ToString("N"), It.IsAny<Exception?>(), It.IsAny<string?>(), It.IsAny<string?>(), It.IsAny<int?>()), Times.Never);
    }

    private static JobRecord InBucketJob(string clusterId)
    {
        var job = PendingSaveJob(clusterId, DateTime.UtcNow);
        job.AssignToBucket(RunnerFixture.ActiveBucket(clusterId, BucketId));
        return job;
    }

    private static JobSavePendingOperation Sut(RunnerFixture f) => new(f.Worker.Object, BucketId);

    private static JobRecord PendingSaveJob(string clusterId, DateTime scheduledAt) => new(clusterId)
    {
        Id = JobMasterRandomUtil.NewGuid4(),
        JobDefinitionId = "def",
        TriggerSourceType = JobRecordTriggerSourceType.Once,
        Priority = JobRecordPriority.Medium,
        ScheduledAt = scheduledAt,
        NextPlanExecutionAt = scheduledAt,
        Status = JobRecordStatus.PendingSave,
        Timeout = TimeSpan.FromSeconds(5),
        MsgData = "{}",
        CreatedAt = DateTime.UtcNow,
    };
}
