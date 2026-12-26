using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Background;

public class JobsExecutionEngineTests
{
    // ── TryOnBoardingJobAsync ─────────────────────────────────────────────────

    [Fact]
    public async Task TryOnBoardingJobAsync_WhenCapacityAvailable_ShouldReturnAccepted()
    {
        var f = JobsExecutionEngineFixture.Create(bufferSize: 5);
        var availabilityBefore = f.Engine.CountOnBoardingAvailability();
        var job = JobsExecutionEngineFixture.CreateInBucketJob();

        var result = await f.Engine.TryOnBoardingJobAsync(job);

        result.Should().Be(OnBoardingResult.Accepted);
        f.Engine.CountOnBoardingAvailability().Should().Be(availabilityBefore - 1);
    }

    [Fact]
    public async Task TryOnBoardingJobAsync_WhenCapacityFull_ShouldReturnBusy()
    {
        const int bufferSize = 3;
        var f = JobsExecutionEngineFixture.Create(bufferSize: bufferSize);

        for (var i = 0; i < bufferSize; i++)
            await f.Engine.TryOnBoardingJobAsync(JobsExecutionEngineFixture.CreateInBucketJob());

        var result = await f.Engine.TryOnBoardingJobAsync(JobsExecutionEngineFixture.CreateInBucketJob());

        result.Should().Be(OnBoardingResult.Busy);
    }

    [Fact]
    public async Task TryOnBoardingJobAsync_WhenCapacityFullButForced_ShouldReturnAccepted()
    {
        const int bufferSize = 3;
        var f = JobsExecutionEngineFixture.Create(bufferSize: bufferSize);

        for (var i = 0; i < bufferSize; i++)
            await f.Engine.TryOnBoardingJobAsync(JobsExecutionEngineFixture.CreateInBucketJob());

        var result = await f.Engine.TryOnBoardingJobAsync(
            JobsExecutionEngineFixture.CreateInBucketJob(), forceIfNoCapacity: true);

        result.Should().Be(OnBoardingResult.Accepted);
    }

    [Fact]
    public async Task TryOnBoardingJobAsync_WhenJobNotYetDue_ShouldReturnTooEarly()
    {
        var f = JobsExecutionEngineFixture.Create();
        var job = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddHours(1));

        var result = await f.Engine.TryOnBoardingJobAsync(job);

        result.Should().Be(OnBoardingResult.TooEarly);
    }

    [Fact]
    public async Task TryOnBoardingJobAsync_WhenProcessDeadlineIsNull_ShouldReturnInvalid()
    {
        var f = JobsExecutionEngineFixture.Create();
        var job = new JobRecord
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = JobRecordStatus.InBucket,
            NextPlanExecutionAt = DateTime.UtcNow.AddMinutes(-1),
            ProcessDeadline = null,
        };

        var result = await f.Engine.TryOnBoardingJobAsync(job);

        result.Should().Be(OnBoardingResult.Invalid);
    }

    [Fact]
    public async Task TryOnBoardingJobAsync_WhenJobNotInBucketStatus_ShouldReturnInvalid()
    {
        var f = JobsExecutionEngineFixture.Create();
        var job = new JobRecord
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = JobRecordStatus.OnMaster,
            NextPlanExecutionAt = DateTime.UtcNow.AddMinutes(-1),
            ProcessDeadline = DateTime.UtcNow.AddMinutes(10),
        };

        var result = await f.Engine.TryOnBoardingJobAsync(job);

        result.Should().Be(OnBoardingResult.Invalid);
    }

    [Fact]
    public async Task TryOnBoardingJobAsync_WhenRecurringScheduleStaticIdle_ShouldMoveToMasterAndReturnMovedToMaster()
    {
        var f = JobsExecutionEngineFixture.Create();
        var sourceId = JobMasterRandomUtil.NewGuid4();
        var job = JobsExecutionEngineFixture.CreateRecurringJob(sourceId);

        var schedule = new RecurringScheduleRecord
        {
            Id = sourceId,
            Status = RecurringScheduleRecordStatus.Active,
            RecurringScheduleType = RecurringScheduleRecordType.Static,
            StaticDefinitionLastEnsured = DateTime.UtcNow.AddHours(-1),
        };
        f.Schedules.Setup(x => x.GetAsync(sourceId)).ReturnsAsync(schedule);

        var result = await f.Engine.TryOnBoardingJobAsync(job);

        result.Should().Be(OnBoardingResult.MovedToMaster);
        job.Status.Should().Be(JobRecordStatus.OnMaster);
        f.SingleUpdateWatcher.Should().ContainSingle(j => j.Id == job.Id);
    }

    // ── PulseAsync / FlushToOnBoardingControlAsync ────────────────────────────

    [Fact]
    public async Task PulseAsync_WhenJobsStaged_ShouldBulkUpdateAsOnboarded()
    {
        var f = JobsExecutionEngineFixture.Create();
        // Future departure: accepted by TryOnBoarding (within 45s window) but won't be
        // pulled into the TaskQueue by EnqueueJobsAsync during this pulse.
        var job = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddSeconds(30));
        await f.Engine.TryOnBoardingJobAsync(job);

        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        await f.Engine.PulseAsync();

        f.BulkUpdateWatcher.Should().ContainSingle(j => j.Id == job.Id);
    }

    [Fact]
    public async Task PulseAsync_WhenNoJobsStaged_ShouldNotCallBulkUpdate()
    {
        var f = JobsExecutionEngineFixture.Create();
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        await f.Engine.PulseAsync();

        f.BulkUpdateWatcher.Should().BeEmpty();
    }

    [Fact]
    public async Task PulseAsync_WhenJobsExceedPartitionSize_ShouldBulkUpdateAllAcrossPartitions()
    {
        // 60 jobs → 2 partitions (50 + 10) inside FlushToOnBoardingControlAsync
        const int jobCount = 60;
        var f = JobsExecutionEngineFixture.Create(bufferSize: jobCount + 10);
        var jobs = JobsExecutionEngineFixture.CreateInBucketJobMany(
            nextPlanExecutionAt: DateTime.UtcNow.AddSeconds(30),
            count: jobCount);

        foreach (var job in jobs)
            await f.Engine.TryOnBoardingJobAsync(job);

        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        await f.Engine.PulseAsync();

        f.BulkUpdateWatcher.Should().HaveCount(jobCount);
        f.BulkUpdateWatcher.Select(j => j.Id).Should()
            .BeEquivalentTo(jobs.Select(j => j.Id));
    }

    [Fact]
    public async Task PulseAsync_WhenBucketNotActive_ShouldNotEnqueueJobsToTaskQueue()
    {
        var f = JobsExecutionEngineFixture.Create();
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(new BucketRecord { ClusterId = f.ClusterId, Id = f.BucketId, Status = BucketRecordStatus.Lost });

        await f.Engine.PulseAsync();

        f.Engine.TaskQueueControl.CountWaiting().Should().Be(0);
    }

    // ── PulseAsync / due staged jobs skip the flush ───────────────────────────

    [Fact]
    public async Task PulseAsync_WhenStagedJobIsDueAndQueueHasRoom_ShouldEnqueueItWithoutTheOnboardedSave()
    {
        var f = JobsExecutionEngineFixture.Create();
        await MoveNextFlushAheadAsync(f);

        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();

        f.BulkUpdateWatcher.Should().NotContain(j => j.Id == job.Id);
        f.SingleUpdateWatcher.Should().Contain(j => j.Id == job.Id && j.Status == JobRecordStatus.Queued);
        f.Engine.TaskQueueControl.Contains(job.Id.ToString()).Should().BeTrue();
    }

    [Fact]
    public async Task PulseAsync_WhenStagedJobIsNotDue_ShouldKeepItStagedForTheFlush()
    {
        var f = JobsExecutionEngineFixture.Create();
        await MoveNextFlushAheadAsync(f);

        var job = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddSeconds(30));
        await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();

        f.SingleUpdateWatcher.Should().NotContain(j => j.Id == job.Id);
        f.Engine.TaskQueueControl.Contains(job.Id.ToString()).Should().BeFalse();
        // One job in OnBoardingControl (from MoveNextFlushAheadAsync), this one still staged.
        f.Engine.CountOnBoardingAvailability().Should().Be(f.BufferSize - 2);
    }

    [Fact]
    public async Task PulseAsync_WhenMoreDueStagedJobsThanQueueRoom_ShouldKeepTheRestStaged()
    {
        // VeryLow: 2 running slots, room for 10 in the waiting queue.
        var f = JobsExecutionEngineFixture.Create(priority: JobPriority.VeryLow, bufferSize: 20);
        await MoveNextFlushAheadAsync(f);

        var jobs = JobsExecutionEngineFixture.CreateInBucketJobMany(count: 12);
        foreach (var job in jobs)
            await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();

        var jobIds = jobs.Select(j => j.Id).ToHashSet();
        f.SingleUpdateWatcher.ToList()
            .Where(j => j.Status == JobRecordStatus.Queued && jobIds.Contains(j.Id))
            .Select(j => j.Id).Distinct()
            .Should().HaveCount(10);
        f.BulkUpdateWatcher.Should().NotContain(j => jobIds.Contains(j.Id));
        // One job in OnBoardingControl (from MoveNextFlushAheadAsync), two still staged.
        f.Engine.CountOnBoardingAvailability().Should().Be(f.BufferSize - 1 - 2);
    }

    [Theory]
    [InlineData(BucketRecordStatus.Completing)]
    [InlineData(BucketRecordStatus.Lost)]
    public async Task PulseAsync_WhenBucketIsNotActive_ShouldNotEnqueueDueStagedJobs(BucketRecordStatus status)
    {
        var f = JobsExecutionEngineFixture.Create();
        await MoveNextFlushAheadAsync(f);

        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        await f.Engine.TryOnBoardingJobAsync(job);

        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(new BucketRecord { ClusterId = f.ClusterId, Id = f.BucketId, Status = status });

        await f.Engine.PulseAsync();

        f.SingleUpdateWatcher.Should().NotContain(j => j.Id == job.Id && j.Status == JobRecordStatus.Queued);
        f.Engine.TaskQueueControl.Contains(job.Id.ToString()).Should().BeFalse();
    }

    [Fact]
    public async Task PulseAsync_WhenDueStagedJobWasTakenElsewhere_ShouldDropItInsteadOfStagingItAgain()
    {
        var f = JobsExecutionEngineFixture.Create();
        await MoveNextFlushAheadAsync(f);

        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        await f.Engine.TryOnBoardingJobAsync(job);

        // PreEnqueue's save conflicts, and master holds a newer version.
        f.Ops.Setup(x => x.Update(It.Is<JobRecord>(j => j.Id == job.Id), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler>()))
            .Throws(new StorageVersionConflictException(job.Id, nameof(JobRecord), job.Version));
        f.Jobs.Setup(x => x.CheckVersionAsync(job.Id, It.IsAny<string?>())).ReturnsAsync(false);

        await f.Engine.PulseAsync();

        f.Engine.TaskQueueControl.Contains(job.Id.ToString()).Should().BeFalse();
        // Only the job from MoveNextFlushAheadAsync is left (in OnBoardingControl): nothing staged.
        f.Engine.CountOnBoardingAvailability().Should().Be(f.BufferSize - 1);
    }

    [Fact]
    public async Task Simulate_WhenStagedJobIsDue_ShouldRunWithoutWaitingForTheFlush()
    {
        var f = JobsExecutionEngineFixture.Create();
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        await MoveNextFlushAheadAsync(f);

        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();
        await Task.Delay(TimeSpan.FromSeconds(1));

        f.MasterHandler.ExecutionCount.Should().Be(1);
        f.BulkUpdateWatcher.Should().NotContain(j => j.Id == job.Id);
        var updates = f.SingleUpdateWatcher.Where(j => j.Id == job.Id).Select(j => j.Status).ToList();
        updates.Should().Equal(JobRecordStatus.Queued, JobRecordStatus.Processing, JobRecordStatus.Succeeded);
    }

    /// <summary>
    /// Runs a first pulse on an Active bucket with a job that isn't due: that first flush sets the next
    /// one 5 to 15 s ahead, so later pulses in the test don't flush. Leaves that job in OnBoardingControl.
    /// </summary>
    private static async Task MoveNextFlushAheadAsync(EngineFixture f)
    {
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        var notDue = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddSeconds(30));
        await f.Engine.TryOnBoardingJobAsync(notDue);
        await f.Engine.PulseAsync();

        f.BulkUpdateWatcher.Should().ContainSingle(j => j.Id == notDue.Id);
        f.BulkUpdateWatcher.Clear();
    }

    // ── PulseAsync / Completing ───────────────────────────────────────────────

    [Fact]
    public async Task PulseAsync_WhenBucketCompleting_ShouldMovePendingJobsToMaster()
    {
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);

        // Push two onboarded jobs with a future departure — they sit in the
        // "pending, not yet ready" portion of OnBoardingControl.
        var job1 = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddMinutes(5));
        var job2 = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddMinutes(5));
        f.Engine.OnBoardingControl.Push(job1, job1.Id.ToString(), DateTime.UtcNow.AddMinutes(5));
        f.Engine.OnBoardingControl.Push(job2, job2.Id.ToString(), DateTime.UtcNow.AddMinutes(5));

        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.CompletingBucket(f.ClusterId, f.BucketId));

        await f.Engine.PulseAsync();

        // Both jobs must be saved as HeldOnMaster, in one bulk save — nothing should remain in OnBoardingControl.
        f.BulkUpdateWatcher.Should().HaveCount(2);
        f.BulkUpdateWatcher.Should().AllSatisfy(j => j.Status.Should().Be(JobRecordStatus.OnMaster));
        f.BulkUpdateWatcher.Select(j => j.Id).Should()
            .BeEquivalentTo(new[] { job1.Id, job2.Id });

        f.Engine.OnBoardingControl.CountAvailability().Should().Be(f.BufferSize);
    }

    [Fact]
    public async Task PulseAsync_WhenBucketCompleting_MovesTheTaskQueuesWaitingJobsToMaster_AndKeepsTheRunningOnes()
    {
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);

        // Every run slot holds a job that never ends; the first one that can't get a slot waits.
        var running = new List<FakeTaskQueueItem<JobRecord>>();
        while (f.Engine.TaskQueueControl.CountWaiting() == 0)
        {
            var job = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow);
            var item = new FakeTaskQueueItem<JobRecord>(job);
            f.Engine.TaskQueueControl.Enqueue(item);
            f.Engine.TaskQueueControl.StartQueuedTasksIfHasSlotAvailable();
            running.Add(item);
        }

        var firstWaiting = running[^1];
        running.RemoveAt(running.Count - 1);
        var secondWaitingJob = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow);
        var secondWaiting = new FakeTaskQueueItem<JobRecord>(secondWaitingJob);
        f.Engine.TaskQueueControl.Enqueue(secondWaiting);

        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.CompletingBucket(f.ClusterId, f.BucketId));

        await f.Engine.PulseAsync();

        f.BulkUpdateWatcher.Should().AllSatisfy(j => j.Status.Should().Be(JobRecordStatus.OnMaster));
        f.BulkUpdateWatcher.Select(j => j.Id).Should()
            .BeEquivalentTo(new[] { firstWaiting.Value.Id, secondWaiting.Value.Id });
        f.Engine.TaskQueueControl.CountWaiting().Should().Be(0);
        f.Engine.TaskQueueControl.CountRunning().Should().Be(running.Count);
        firstWaiting.IsStarted.Should().BeFalse();
        secondWaiting.IsStarted.Should().BeFalse();
        f.Ops.Verify(x => x.MarkBucketAsReadyToDrainAsync(f.BucketId), Times.Never); // still running
    }

    [Fact]
    public async Task PulseAsync_WhenBucketCompletingAndJobExceedsDeadline_ShouldStillAttemptToMoveToMaster()
    {
        // ExceedProcessDeadline is unreliable on transport-layer data — we no longer skip
        // expired jobs during the Completing drain. Both jobs are moved to master; one another
        // runner already claimed fails the version check and isn't saved.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);

        var expiredJob = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddMinutes(5));
        expiredJob.ProcessDeadline = DateTime.UtcNow.AddMinutes(-5);

        var validJob = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddMinutes(5));

        f.Engine.OnBoardingControl.Push(expiredJob, expiredJob.Id.ToString(), DateTime.UtcNow.AddMinutes(5));
        f.Engine.OnBoardingControl.Push(validJob, validJob.Id.ToString(), DateTime.UtcNow.AddMinutes(5));

        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.CompletingBucket(f.ClusterId, f.BucketId));

        await f.Engine.PulseAsync();

        // Both jobs are upserted as OnMaster — expired job is no longer silently skipped.
        f.BulkUpdateWatcher.Should().HaveCount(2);
        f.BulkUpdateWatcher.Should().AllSatisfy(j => j.Status.Should().Be(JobRecordStatus.OnMaster));
        f.BulkUpdateWatcher.Select(j => j.Id).Should()
            .BeEquivalentTo(new[] { expiredJob.Id, validJob.Id });
    }

    // ReadyToDrain and the later ones, or a deleted bucket (null): a job onboarded then would sit in an engine that no
    // longer pulses.
    [Theory]
    [InlineData(BucketRecordStatus.Completing)]
    [InlineData(BucketRecordStatus.ReadyToDrain)]
    [InlineData(BucketRecordStatus.Draining)]
    [InlineData(BucketRecordStatus.Lost)]
    [InlineData(null)]
    public async Task TryOnBoardingJobAsync_WhenBucketIsNotActive_ShouldMoveJobToMasterAndReturnMovedToMaster(BucketRecordStatus? status)
    {
        var f = JobsExecutionEngineFixture.Create();
        var job = JobsExecutionEngineFixture.CreateInBucketJob();

        BucketRecord? bucket = null;
        if (status.HasValue)
        {
            bucket = JobsExecutionEngineFixture.CompletingBucket(f.ClusterId, f.BucketId);
            bucket.Status = status.Value;
        }

        f.Buckets.Setup(x => x.Get(f.BucketId)).Returns(bucket);

        var result = await f.Engine.TryOnBoardingJobAsync(job);

        result.Should().Be(OnBoardingResult.MovedToMaster);
        job.Status.Should().Be(JobRecordStatus.OnMaster);
        f.SingleUpdateWatcher.Should().ContainSingle(j =>
            j.Id == job.Id && j.Status == JobRecordStatus.OnMaster);
    }

    [Fact]
    public async Task PulseAsync_WhenBucketCompletingAndEngineIsIdle_ShouldMarkBucketAsReadyToDrain()
    {
        // Engine is idle: no staged, onboarded, waiting, or running jobs.
        var f = JobsExecutionEngineFixture.Create();

        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.CompletingBucket(f.ClusterId, f.BucketId));

        await f.Engine.PulseAsync();

        f.Ops.Verify(x => x.MarkBucketAsReadyToDrainAsync(f.BucketId), Times.Once);
    }

    [Fact]
    public async Task PulseAsync_WhenBucketCompletingAndOnBoardingControlHasJobs_ShouldNotMarkReadyToDrainUntilDrained()
    {
        // Push a job into OnBoardingControl before the pulse. PullPendingJobsAsync will drain
        // it during the same pulse, so the engine becomes idle and ReadyToDrain is triggered.
        // A second pulse with nothing remaining should also trigger it.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);

        var job = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddMinutes(5));
        f.Engine.OnBoardingControl.Push(job, job.Id.ToString(), DateTime.UtcNow.AddMinutes(5));

        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.CompletingBucket(f.ClusterId, f.BucketId));

        await f.Engine.PulseAsync();

        // After drain the engine is idle — ReadyToDrain must be signalled.
        f.Engine.OnBoardingControl.CountItems().Should().Be(0);
        f.Ops.Verify(x => x.MarkBucketAsReadyToDrainAsync(f.BucketId), Times.Once);
    }

    // ── FlushToMasterAsync ────────────────────────────────────────────────────

    [Fact]
    public async Task FlushToMasterAsync_WhenJobsStaged_ShouldMarkAllOnMasterAndBulkUpdate()
    {
        var f = JobsExecutionEngineFixture.Create();
        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.FlushToMasterAsync();

        job.Status.Should().Be(JobRecordStatus.OnMaster);
        f.Ops.Verify(
            x => x.BulkUpdateAsync(It.Is<BulkJobUpdateRequest>(r => r.JobIds.Contains(job.Id))),
            Times.Once);
    }

    [Fact]
    public async Task FlushToMasterAsync_WhenJobsExceedPartitionSize_ShouldCallBulkUpdateMultipleTimes()
    {
        // 60 jobs → 2 partitions (50 + 10) inside FlushToMasterAsync
        const int jobCount = 60;
        var f = JobsExecutionEngineFixture.Create(bufferSize: jobCount + 10);
        var jobs = JobsExecutionEngineFixture.CreateInBucketJobMany(count: jobCount);

        foreach (var job in jobs)
            await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.FlushToMasterAsync();

        jobs.Should().AllSatisfy(j => j.Status.Should().Be(JobRecordStatus.OnMaster));
        f.Ops.Verify(x => x.BulkUpdateAsync(It.IsAny<BulkJobUpdateRequest>()), Times.Exactly(2));
    }

    [Fact]
    public async Task FlushToMasterAsync_WhenBulkUpdateThrows_ShouldNotRethrow()
    {
        var f = JobsExecutionEngineFixture.Create();
        await f.Engine.TryOnBoardingJobAsync(JobsExecutionEngineFixture.CreateInBucketJob());

        f.Jobs.Setup(x => x.BulkUpdateAsync(It.IsAny<BulkJobUpdateRequest>(), It.IsAny<OperationThrottler>()))
            .ThrowsAsync(new Exception("db unavailable"));

        var act = async () => await f.Engine.FlushToMasterAsync();

        await act.Should().NotThrowAsync();
    }

    // ── Simulation ────────────────────────────────────────────────────────────

    [Fact]
    public async Task Simulate_SinglePulse_ShouldExecuteAllReadyJobs()
    {
        // High priority = 5 parallel slots, 65 ms priority delay per slot.
        // 5 jobs fit in one pulse and run concurrently — 1 s wait is ample.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        var jobs = JobsExecutionEngineFixture.CreateInBucketJobMany(count: 5);
        foreach (var job in jobs)
            await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();

        await Task.Delay(TimeSpan.FromSeconds(1));

        f.BulkUpdateWatcher.Should().HaveCount(5);
        f.BulkUpdateWatcher.Should().AllSatisfy(j => j.Status.Should().Be(JobRecordStatus.Onboarded));

        // Each job produces 3 single-updates: Queued → Processing → Succeeded
        f.SingleUpdateWatcher.Should().HaveCount(15);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Queued).Should().HaveCount(5);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Processing).Should().HaveCount(5);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Succeeded).Should().HaveCount(5);

        f.MasterHandler.ExecutionCount.Should().Be(5);
        f.MasterHandler.ExecutedJobs.Select(j => j.JobDefinitionId)
            .Should().AllBe(FakeJobMasterHandler.DefinitionId);

        AssertControlsEmpty(f);
    }

    [Fact]
    public async Task Simulate_MultiPulse_ShouldProcessJobsAsTheyBecomeReady()
    {
        // Batch A is past-due (executes on pulse 1).
        // Batch B departs 300 ms later (needs pulse 2 after the wait).
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        var batchA = JobsExecutionEngineFixture.CreateInBucketJobMany(count: 3);
        var batchB = JobsExecutionEngineFixture.CreateInBucketJobMany(
            nextPlanExecutionAt: DateTime.UtcNow.AddMilliseconds(300), count: 2);

        foreach (var job in batchA.Concat(batchB))
            await f.Engine.TryOnBoardingJobAsync(job);

        // Pulse 1 — flushes all 5 to OnBoardingControl; batch A is ready, batch B departs later.
        await f.Engine.PulseAsync();

        f.BulkUpdateWatcher.Should().HaveCount(5);

        await Task.Delay(TimeSpan.FromSeconds(1));

        f.MasterHandler.ExecutionCount.Should().Be(3); // only batch A ran
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Queued).Should().HaveCount(3);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Processing).Should().HaveCount(3);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Succeeded).Should().HaveCount(3);

        // Wait past batch B departure time, then pulse again.
        await Task.Delay(TimeSpan.FromMilliseconds(300));
        await f.Engine.PulseAsync();

        await Task.Delay(TimeSpan.FromSeconds(1));

        f.MasterHandler.ExecutionCount.Should().Be(5); // all done
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Queued).Should().HaveCount(5);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Processing).Should().HaveCount(5);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Succeeded).Should().HaveCount(5);

        AssertControlsEmpty(f);
    }

    [Fact]
    public async Task Simulate_ManyJobs_ShouldProcessAllAcrossPartitionsAndSlots()
    {
        // 25 jobs, High priority (5 slots) → 5 concurrent waves of 5.
        // BulkUpdateAsync is called in 1 partition (25 < 50).
        const int jobCount = 25;
        var f = JobsExecutionEngineFixture.Create(bufferSize: jobCount + 5);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        var jobs = JobsExecutionEngineFixture.CreateInBucketJobMany(count: jobCount);
        foreach (var job in jobs)
            await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();

        // 25 jobs ÷ 5 slots = 5 waves × 250 ms each → ~1.25 s; 4 s gives plenty of margin.
        await Task.Delay(TimeSpan.FromSeconds(4));

        f.BulkUpdateWatcher.Should().HaveCount(jobCount);
        f.BulkUpdateWatcher.Should().AllSatisfy(j => j.Status.Should().Be(JobRecordStatus.Onboarded));

        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Queued).Should().HaveCount(jobCount);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Processing).Should().HaveCount(jobCount);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Succeeded).Should().HaveCount(jobCount);

        f.MasterHandler.ExecutionCount.Should().Be(jobCount);

        AssertControlsEmpty(f);
    }

    [Fact]
    public async Task Simulate_WhenAllJobsFail_ShouldMarkAllAsFailed()
    {
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        f.MasterHandler.ShouldFail = _ => true;

        var jobs = JobsExecutionEngineFixture.CreateInBucketJobMany(count: 5);
        foreach (var job in jobs)
            await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();

        await Task.Delay(TimeSpan.FromSeconds(1));

        f.BulkUpdateWatcher.Should().HaveCount(5);
        f.BulkUpdateWatcher.Should().AllSatisfy(j => j.Status.Should().Be(JobRecordStatus.Onboarded));

        // Each job: Queued (PreEnqueuedAsync) → Processing (ExecuteJobAsync start) → Failed (HandleErrorAsync)
        f.SingleUpdateWatcher.Should().HaveCount(15);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Queued).Should().HaveCount(5);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Processing).Should().HaveCount(5);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Failed).Should().HaveCount(5);

        f.MasterHandler.ExecutionCount.Should().Be(0);

        AssertControlsEmpty(f);
    }

    [Fact]
    public async Task Simulate_WhenSomeJobsFail_ShouldMarkOnlyFailedJobsFailed()
    {
        // 6 jobs: first 3 fail, last 3 succeed.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        var failingJobs = JobsExecutionEngineFixture.CreateInBucketJobMany(count: 3);
        var succeedingJobs = JobsExecutionEngineFixture.CreateInBucketJobMany(count: 3);
        var failingIds = failingJobs.Select(j => j.Id).ToHashSet();

        f.MasterHandler.ShouldFail = ctx => failingIds.Contains(ctx.Id);

        foreach (var job in failingJobs.Concat(succeedingJobs))
            await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();

        await Task.Delay(TimeSpan.FromSeconds(1));

        f.BulkUpdateWatcher.Should().HaveCount(6);

        f.SingleUpdateWatcher.Should().HaveCount(18); // 6 jobs × 3 updates each
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Queued).Should().HaveCount(6);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Processing).Should().HaveCount(6);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Failed).Should().HaveCount(3);
        f.SingleUpdateWatcher.Where(j => j.Status == JobRecordStatus.Succeeded).Should().HaveCount(3);

        f.MasterHandler.ExecutionCount.Should().Be(3);

        AssertControlsEmpty(f);
    }

    [Fact]
    public async Task Simulate_WhenHandlerHonoursTheCancellationToken_TimeoutStopsItAndRetries()
    {
        // The handler gets JobContext.CancellationToken, cancelled at its Timeout counted from the handler's start: a
        // handler passing it on stops, and the attempt counts as timed out and is retried.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));
        f.MasterHandler.RunUntilCancelled = true;

        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        job.Timeout = TimeSpan.FromMilliseconds(200);
        job.MaxNumberOfRetries = 3;
        await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();
        await Task.Delay(TimeSpan.FromSeconds(4));

        var retried = f.SingleUpdateWatcher.Should().ContainSingle(j => j.Status == JobRecordStatus.OnMaster).Subject;
        retried.NumberOfFailures.Should().Be(1);
        retried.NextPlanExecutionAt.Should().BeAfter(DateTime.UtcNow);
        f.MasterHandler.ExecutionCount.Should().Be(0);

        AssertControlsEmpty(f);
    }

    [Fact]
    public async Task Simulate_WhenTheWorkBeforeTheHandlerIsSlow_TheHandlerStillGetsItsFullTimeout()
    {
        // The "Processing" write takes 3.2 s, longer than Timeout + the old 2.5 s grace; the handler needs 250 ms of its
        // 400 ms Timeout. The clock starts with the handler, so it succeeds.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));
        f.Ops.Setup(x => x.UpdateAsync(It.Is<JobRecord>(j => j.Status == JobRecordStatus.Processing), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler>()))
            .Returns(() => Task.Delay(TimeSpan.FromMilliseconds(3200)));
        f.MasterHandler.RunFor = TimeSpan.FromMilliseconds(250);

        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        job.Timeout = TimeSpan.FromMilliseconds(400);
        job.MaxNumberOfRetries = 3;
        await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();
        await Task.Delay(TimeSpan.FromSeconds(5));

        f.MasterHandler.ExecutionCount.Should().Be(1);
        f.SingleUpdateWatcher.Should().Contain(j => j.Id == job.Id && j.Status == JobRecordStatus.Succeeded);
        f.SingleUpdateWatcher.Should().OnlyContain(j => j.NumberOfFailures == 0);
    }

    [Fact]
    public async Task Simulate_WhenTheWorkerStopsDuringTheHandler_TheJobIsInterruptedNotFailed()
    {
        // The engine's stop aborts the running job (after its own wait); a handler honouring the token stops, and that
        // isn't the job's failure.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));
        f.MasterHandler.RunUntilCancelled = true;

        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        job.Timeout = TimeSpan.FromMinutes(5);
        job.MaxNumberOfRetries = 3;
        await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();
        await Task.Delay(TimeSpan.FromMilliseconds(500));
        await f.Engine.FlushToMasterAsync();
        await Task.Delay(TimeSpan.FromSeconds(1));

        f.SingleUpdateWatcher.Should().Contain(j => j.Id == job.Id && j.Status == JobRecordStatus.OnMaster && j.NumberOfFailures == 0);
        f.SingleUpdateWatcher.Should().NotContain(j => j.Status == JobRecordStatus.Failed || j.NumberOfFailures > 0);
    }

    [Fact]
    public async Task Simulate_WhenSavingTheSuccessFails_DoesNotCountAFailureNorRetry()
    {
        // The handler did its work; only the master write after it failed. Not the job's failure.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));
        f.Ops.Setup(x => x.UpdateAsync(It.Is<JobRecord>(j => j.Status == JobRecordStatus.Succeeded), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler>()))
            .ThrowsAsync(new TimeoutException("master down"));

        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        job.MaxNumberOfRetries = 3;
        await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();
        await Task.Delay(TimeSpan.FromSeconds(1));

        f.MasterHandler.ExecutionCount.Should().Be(1);
        f.SingleUpdateWatcher.Should().NotContain(j => j.Status == JobRecordStatus.Failed || j.Status == JobRecordStatus.OnMaster);
        f.SingleUpdateWatcher.Should().OnlyContain(j => j.NumberOfFailures == 0);
    }

    [Fact]
    public async Task Simulate_WhenTheWorkerIsStopping_PutsTheJobBackWithoutRunningIt()
    {
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        await f.Engine.TryOnBoardingJobAsync(job);
        f.Worker.SetupGet(x => x.StopImmediatelyRequested).Returns(true);

        await f.Engine.PulseAsync();
        await Task.Delay(TimeSpan.FromSeconds(1));

        f.MasterHandler.ExecutionCount.Should().Be(0);
        f.SingleUpdateWatcher.Should().Contain(j => j.Id == job.Id && j.Status == JobRecordStatus.OnMaster && j.NumberOfFailures == 0);
        f.SingleUpdateWatcher.Should().NotContain(j => j.Status == JobRecordStatus.Processing || j.Status == JobRecordStatus.Failed);
    }

    [Fact]
    public async Task Simulate_WhenTheAppContainerIsDisposedBeforeTheHandler_PutsTheJobBackWithoutAFailure()
    {
        // Resolving the handler through the app's (disposed) container throws before the handler starts.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));
        f.ScopeServices.Setup(x => x.GetService(typeof(FakeJobMasterHandler))).Throws(new ObjectDisposedException("IServiceProvider"));

        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        job.MaxNumberOfRetries = 3;
        await f.Engine.TryOnBoardingJobAsync(job);

        await f.Engine.PulseAsync();
        await Task.Delay(TimeSpan.FromSeconds(1));

        f.MasterHandler.ExecutionCount.Should().Be(0);
        f.SingleUpdateWatcher.Should().Contain(j => j.Id == job.Id && j.Status == JobRecordStatus.OnMaster && j.NumberOfFailures == 0);
        f.SingleUpdateWatcher.Should().NotContain(j => j.Status == JobRecordStatus.Failed || j.NumberOfFailures > 0);
    }

    // ── Abort ─────────────────────────────────────────────────────────────────
    // A pulse reads the abort signals at most once a second: each test waits past that before the pulse that should see
    // a new signal or ack one. The decision reads the job from master: StoreJob sets what that read returns.

    [Fact]
    public async Task Abort_WhenTheHandlerHonoursTheToken_EndsAbortedNotRetried_AndAcksTheSignal()
    {
        var f = ActiveFixture();
        f.MasterHandler.RunUntilCancelled = true;
        var job = await StartJobAsync(f);
        StoreJob(f, job, JobRecordStatus.Processing);

        SendAbort(f, job);
        await PulseAfterTheNextCheckAsync(f);
        await Task.Delay(TimeSpan.FromMilliseconds(500));

        var aborted = f.SingleUpdateWatcher.Should().ContainSingle(j => j.Id == job.Id && j.Status == JobRecordStatus.Aborted).Subject;
        aborted.NumberOfFailures.Should().Be(0);
        f.SingleUpdateWatcher.Should().NotContain(j => j.Status == JobRecordStatus.OnMaster || j.Status == JobRecordStatus.Failed);

        await PulseAfterTheNextCheckAsync(f);
        f.AckedAbortSignals.Should().Equal(JobAbortSignals.ResourceId(job.Id));
        AssertControlsEmpty(f);
    }

    [Fact]
    public async Task Abort_WhenTheHandlerIgnoresTheTokenThenThrows_EndsAbortedNotRetried()
    {
        var f = ActiveFixture();
        f.MasterHandler.BlockUntil = new TaskCompletionSource();
        f.MasterHandler.ShouldFail = _ => true;
        var job = await StartJobAsync(f);
        StoreJob(f, job, JobRecordStatus.Processing);

        SendAbort(f, job);
        await PulseAfterTheNextCheckAsync(f);
        await Task.Delay(TimeSpan.FromMilliseconds(300));

        // Still running: the handler doesn't observe its token.
        f.SingleUpdateWatcher.Should().NotContain(j => j.Status == JobRecordStatus.Aborted);

        f.MasterHandler.BlockUntil.SetResult();
        await Task.Delay(TimeSpan.FromMilliseconds(500));

        f.SingleUpdateWatcher.Should().ContainSingle(j => j.Id == job.Id && j.Status == JobRecordStatus.Aborted)
            .Which.NumberOfFailures.Should().Be(0);
        f.SingleUpdateWatcher.Should().NotContain(j => j.Status == JobRecordStatus.OnMaster || j.Status == JobRecordStatus.Failed);
    }

    [Fact]
    public async Task Abort_WhenTheHandlerIgnoresTheTokenThenFinishes_EndsSucceeded_AndAcksTheSignal()
    {
        var f = ActiveFixture();
        f.MasterHandler.BlockUntil = new TaskCompletionSource();
        var job = await StartJobAsync(f);
        StoreJob(f, job, JobRecordStatus.Processing);

        SendAbort(f, job);
        await PulseAfterTheNextCheckAsync(f);
        f.MasterHandler.BlockUntil.SetResult();
        await Task.Delay(TimeSpan.FromMilliseconds(500));

        f.MasterHandler.ExecutionCount.Should().Be(1);
        f.SingleUpdateWatcher.Should().Contain(j => j.Id == job.Id && j.Status == JobRecordStatus.Succeeded);
        f.SingleUpdateWatcher.Should().NotContain(j => j.Status == JobRecordStatus.Aborted);

        await PulseAfterTheNextCheckAsync(f);
        f.AckedAbortSignals.Should().Equal(JobAbortSignals.ResourceId(job.Id));
    }

    [Fact]
    public async Task Abort_WhenTheJobWaitsInOnboarding_SavesTheStoredCopyAborted_AndAcksTheSignal()
    {
        var f = ActiveFixture();
        var job = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddSeconds(20));
        job.ScheduledAt = job.NextPlanExecutionAt!.Value;
        await f.Engine.TryOnBoardingJobAsync(job);
        await f.Engine.PulseAsync(); // flushed to onboarding; not due yet
        f.Engine.OnBoardingControl.Contains(job.Id.ToString()).Should().BeTrue();
        StoreJob(f, job, JobRecordStatus.Onboarded);

        SendAbort(f, job);
        await PulseAfterTheNextCheckAsync(f);

        f.MasterHandler.ExecutionCount.Should().Be(0);
        f.BulkUpdateWatcher.Should().ContainSingle(j => j.Id == job.Id && j.Status == JobRecordStatus.Aborted);

        await PulseAfterTheNextCheckAsync(f);
        f.AckedAbortSignals.Should().Equal(JobAbortSignals.ResourceId(job.Id));
    }

    [Fact]
    public async Task Abort_WhenANewSignalComesForAJobWhoseSignalWasHandled_AbortsIt()
    {
        var f = ActiveFixture();
        var job = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddSeconds(20));
        job.ScheduledAt = job.NextPlanExecutionAt!.Value;
        await f.Engine.TryOnBoardingJobAsync(job);
        await f.Engine.PulseAsync(); // flushed to onboarding; not due yet

        // A signal for a job held elsewhere: stays in memory the whole time.
        SendAbort(f, JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddMinutes(5)));

        // First signal: for another run, so handled and acked without aborting.
        StoreJob(f, job, JobRecordStatus.Onboarded, scheduledAt: job.ScheduledAt.AddHours(1));
        SendAbort(f, job);
        await PulseAfterTheNextCheckAsync(f);
        f.AckedAbortSignals.Should().Equal(JobAbortSignals.ResourceId(job.Id));
        await PulseAfterTheNextCheckAsync(f); // the signal is gone from memory

        // A new signal for the job's current run.
        StoreJob(f, job, JobRecordStatus.Onboarded);
        SendAbort(f, job);
        await PulseAfterTheNextCheckAsync(f);

        f.BulkUpdateWatcher.Should().ContainSingle(j => j.Id == job.Id && j.Status == JobRecordStatus.Aborted);
    }

    [Fact]
    public async Task Abort_WhenTheJobIsStagedToFlush_SavesTheStoredCopyAborted_AndAcksTheSignal()
    {
        var f = ActiveFixture();
        await MoveNextFlushAheadAsync(f); // the next flush is 5 to 15 s away: the job below stays staged
        var job = JobsExecutionEngineFixture.CreateInBucketJob(nextPlanExecutionAt: DateTime.UtcNow.AddSeconds(30));
        job.ScheduledAt = job.NextPlanExecutionAt!.Value;
        await f.Engine.TryOnBoardingJobAsync(job);
        StoreJob(f, job, JobRecordStatus.InBucket);

        SendAbort(f, job);
        await PulseAfterTheNextCheckAsync(f);

        f.BulkUpdateWatcher.Should().ContainSingle(j => j.Id == job.Id && j.Status == JobRecordStatus.Aborted);
        // Taken out of the staging list: only the job from MoveNextFlushAheadAsync is left, in onboarding.
        f.Engine.CountOnBoardingAvailability().Should().Be(f.BufferSize - 1);
        f.Engine.OnBoardingControl.Contains(job.Id.ToString()).Should().BeFalse();

        await PulseAfterTheNextCheckAsync(f);
        f.AckedAbortSignals.Should().Equal(JobAbortSignals.ResourceId(job.Id));
    }

    [Fact]
    public async Task Abort_WhenTheSignalIsForAnotherRun_DoesNotAbort_AndAcksTheSignal()
    {
        // The job was rescheduled after the abort was asked: the signal names the earlier run.
        var f = ActiveFixture();
        f.MasterHandler.BlockUntil = new TaskCompletionSource();
        var job = await StartJobAsync(f);
        StoreJob(f, job, JobRecordStatus.Processing, scheduledAt: job.ScheduledAt.AddHours(1));

        SendAbort(f, job);
        await PulseAfterTheNextCheckAsync(f);
        await PulseAfterTheNextCheckAsync(f);
        f.MasterHandler.BlockUntil.SetResult();
        await Task.Delay(TimeSpan.FromMilliseconds(500));

        f.AckedAbortSignals.Should().Equal(JobAbortSignals.ResourceId(job.Id));
        f.MasterHandler.ExecutionCount.Should().Be(1);
        f.SingleUpdateWatcher.Should().Contain(j => j.Id == job.Id && j.Status == JobRecordStatus.Succeeded);
        f.SingleUpdateWatcher.Should().NotContain(j => j.Status == JobRecordStatus.Aborted);
    }

    private static EngineFixture ActiveFixture()
    {
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        f.ClusterCfg.Setup(x => x.Get()).Returns(JobsExecutionEngineFixture.ActiveClusterConfig(f.ClusterId));
        f.Buckets.Setup(x => x.Get(f.BucketId)).Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));
        return f;
    }

    // Onboards a due job and pulses, so its handler is running when this returns.
    private static async Task<JobRecord> StartJobAsync(EngineFixture f)
    {
        var job = JobsExecutionEngineFixture.CreateInBucketJob();
        job.ScheduledAt = DateTime.UtcNow.AddMinutes(-1);
        job.MaxNumberOfRetries = 3;
        await f.Engine.TryOnBoardingJobAsync(job);
        await f.Engine.PulseAsync();
        await Task.Delay(TimeSpan.FromMilliseconds(300));
        return job;
    }

    // What reading the job from master returns: a copy in this status (and run).
    private static void StoreJob(EngineFixture f, JobRecord job, JobRecordStatus status, DateTime? scheduledAt = null)
    {
        f.Jobs.Setup(x => x.QueryAsync(It.Is<JobQueryCriteria>(c => c.JobIds.Contains(job.Id))))
            .ReturnsAsync(() => new List<JobRecord>
            {
                new()
                {
                    Id = job.Id,
                    Status = status,
                    ScheduledAt = scheduledAt ?? job.ScheduledAt,
                    NextPlanExecutionAt = job.NextPlanExecutionAt,
                    JobDefinitionId = job.JobDefinitionId,
                    Timeout = job.Timeout,
                },
            });
    }

    private static void SendAbort(EngineFixture f, JobRecord job)
    {
        lock (f.AbortSignals)
        {
            f.AbortSignals.Add(new SignalRecord
            {
                Type = SignalType.JobAbort,
                ResourceId = JobAbortSignals.ResourceId(job.Id),
                Data = JobAbortSignals.Data(job.ScheduledAt),
            });
        }
    }

    private static async Task PulseAfterTheNextCheckAsync(EngineFixture f)
    {
        await Task.Delay(TimeSpan.FromMilliseconds(1100));
        await f.Engine.PulseAsync();
    }

    // ── CheckDeadlineJobsAsync ────────────────────────────────────────────────

    [Fact]
    public async Task CheckDeadline_WhenUntrackedJobWithCapacityAvailable_ShouldMoveToMaster()
    {
        // Engine is empty (no staged, onboarded, or running jobs) so the job is untracked
        // and the bucket has full capacity → it must be moved to HeldOnMaster.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        var deadlineJob = JobsExecutionEngineFixture.CreateDeadlineExceededJob();

        f.Jobs.Setup(x => x.QueryAsync(It.IsAny<JobQueryCriteria>()))
            .ReturnsAsync(new List<JobRecord> { deadlineJob });

        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        await f.Engine.PulseAsync();

        f.Ops.Verify(
            x => x.BulkUpdateAsync(It.Is<BulkJobUpdateRequest>(r => r.JobIds.Contains(deadlineJob.Id))),
            Times.Once);
    }

    [Fact]
    public async Task CheckDeadline_WhenJobIsTrackedByOnBoardingControl_ShouldSkipIt()
    {
        // The job is already inside OnBoardingControl — the safety guard must skip it
        // even though the deadline query returns it.
        var f = JobsExecutionEngineFixture.Create(bufferSize: 10);
        var trackedJob = JobsExecutionEngineFixture.CreateDeadlineExceededJob();

        f.Engine.OnBoardingControl.Push(
            trackedJob, trackedJob.Id.ToString(), trackedJob.GetSafeNextPlanExecutionAt());

        f.Jobs.Setup(x => x.QueryAsync(It.IsAny<JobQueryCriteria>()))
            .ReturnsAsync(new List<JobRecord> { trackedJob });

        f.Buckets.Setup(x => x.Get(f.BucketId))
            .Returns(JobsExecutionEngineFixture.ActiveBucket(f.ClusterId, f.BucketId));

        await f.Engine.PulseAsync();

        // Neither watcher should have received the job.
        f.BulkUpdateWatcher.Should().NotContain(j => j.Id == trackedJob.Id);
        f.Ops.Verify(
            x => x.BulkUpdateAsync(It.Is<BulkJobUpdateRequest>(r => r.JobIds.Contains(trackedJob.Id))),
            Times.Never);
    }


    // ── helpers ───────────────────────────────────────────────────────────────

    /// <summary>
    /// Drains completed task slots then asserts both controls are fully empty.
    /// Call after all background tasks have had time to finish.
    /// </summary>
    private static void AssertControlsEmpty(EngineFixture f)
    {
        f.Engine.TaskQueueControl.StartQueuedTasksIfHasSlotAvailable();

        f.Engine.TaskQueueControl.CountWaiting().Should().Be(0);
        f.Engine.TaskQueueControl.CountRunning().Should().Be(0);
        f.Engine.OnBoardingControl.CountAvailability().Should().Be(f.BufferSize);
    }
}
