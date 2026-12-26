using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;
using JobMaster.Sdk.Utils;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Background;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Background.Runners;

public class WorkerClusterOperationsTests
{
    private const string BucketId = "bucket-1";

    [Fact]
    public async Task BulkDispatchJobsToBucketAsync_WhenTheBucketEngineIsOnAnotherWorkerOfThisProcess_InjectsIntoIt()
    {
        var f = RunnerFixture.Create();
        var bucket = RunnerFixture.ActiveBucket(f.ClusterId, BucketId);
        var job = new JobRecord(f.ClusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            ScheduledAt = DateTime.UtcNow,
            NextPlanExecutionAt = DateTime.UtcNow,
        };
        job.AssignToBucket(bucket);

        var engine = new Mock<IJobsExecutionEngine>();
        engine.Setup(x => x.HasOnBoardingAvailability()).Returns(true);
        engine.Setup(x => x.TryOnBoardingJobAsync(It.IsAny<JobRecord>(), It.IsAny<bool>())).ReturnsAsync(OnBoardingResult.Accepted);
        var otherWorker = new Mock<IJobMasterBackgroundAgentWorker>();
        otherWorker.Setup(x => x.GetEngine(BucketId)).Returns(engine.Object);
        var runtime = new Mock<IJobMasterRuntime>();
        runtime.Setup(x => x.GetAllWorkers()).Returns(new[] { f.Worker.Object, otherWorker.Object });

        var sut = new WorkerClusterOperations(
            f.Worker.Object.ClusterConnConfig.CastToEngineConfig(), f.JobsDispatcher, f.JobsService, f.Locker, f.Buckets,
            f.AgentWorkers, f.RecurringSchedulesService, f.Logger.Object,
            new ClusterStorageExceptionClassifier(f.Worker.Object.ClusterConnConfig.CastToEngineConfig(), Array.Empty<IStorageExceptionClassifier>()),
            runtime.Object); // f.Worker has no engine for the bucket

        await sut.BulkDispatchJobsToBucketAsync(bucket, new List<JobRecord> { job });

        engine.Verify(x => x.TryOnBoardingJobAsync(job, true), Times.Once);
        f.JobsDispatcher.PublishedForProcessing.Should().BeEmpty();
    }
}
