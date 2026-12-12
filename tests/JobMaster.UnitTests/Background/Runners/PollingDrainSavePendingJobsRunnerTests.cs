using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Runners;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Background.Runners.DrainRunners;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// <see cref="PollingDrainSavePendingJobsRunner"/>: a draining bucket's pending-save jobs are all held on master
/// (never dispatched, even when due now), and their messages acked once on master.
/// </summary>
public class PollingDrainSavePendingJobsRunnerTests
{
    private const string TestBucketId = "drain-bucket";

    private static PollingDrainSavePendingJobsRunner CreateRunner(RunnerFixture f)
    {
        var runner = new PollingDrainSavePendingJobsRunner(f.Worker.Object);
        runner.DefineBucket(f.Bucket(TestBucketId));
        return runner;
    }

    private static JobRecord DueNowJob()
        => new()
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = JobRecordStatus.PendingSave,
            BucketId = TestBucketId,
            NextPlanExecutionAt = DateTime.UtcNow,
        };

    [Fact]
    public async Task OnTickAsync_WhenBucketIsNotDraining_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        f.Buckets.Buckets.Add(RunnerFixture.ActiveBucket(f.ClusterId, TestBucketId));
        f.JobsDispatcher.PendingQueue.Add(DueNowJob());

        var result = await CreateRunner(f).OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
        f.JobsDispatcher.PendingQueue.Should().HaveCount(1);
    }

    [Fact]
    public async Task OnTickAsync_WhenDraining_HoldsEveryJobOnMaster_AcksAndDispatchesNothing()
    {
        var f = RunnerFixture.Create();
        f.Buckets.Buckets.Add(RunnerFixture.DrainingBucket(f.ClusterId, TestBucketId));
        var job = DueNowJob();
        f.JobsDispatcher.PendingQueue.Add(job);

        var result = await CreateRunner(f).OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.JobsService.Jobs.Should().ContainSingle(j => j.Id == job.Id && j.Status == JobRecordStatus.OnMaster);
        f.JobsDispatcher.AckedKeys.Should().HaveCount(1);
        f.JobsDispatcher.LeasedJobs.Should().BeEmpty();
        f.JobsDispatcher.PublishedForProcessing.Should().BeEmpty();
    }

    [Fact]
    public async Task OnTickAsync_WhenJobIsNotConfirmedOnMaster_ReturnsFailed_AndLeavesItsMessageLeased()
    {
        var f = RunnerFixture.Create();
        f.Buckets.Buckets.Add(RunnerFixture.DrainingBucket(f.ClusterId, TestBucketId));
        var job = DueNowJob();
        f.JobsService.UnknownOnInsert.Add(job.Id);
        f.JobsDispatcher.PendingQueue.Add(job);

        var result = await CreateRunner(f).OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Failed);
        f.JobsDispatcher.AckedKeys.Should().BeEmpty();
        f.JobsDispatcher.LeasedJobs.Values.Should().ContainSingle(j => j.Id == job.Id);
    }
}
