using JobMaster.Sdk.Utils;
using JobMaster.Engine.Models;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Services.Master;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.UnitTests.Services.Master;

public class MasterJobsServiceTests
{
    // ── ValidateJobExecutionOutcome: only Succeeded/Failed status are outcome-restricted ─────────────
    // A Failed execution outcome is valid alongside any status except Succeeded -- e.g. TryRetry()
    // (JobRecord.cs) sets Status back to OnMaster, not Failed, when retries remain, so recording
    // that attempt's Failed execution alongside OnMaster status must be accepted. The only two
    // invariants actually enforced: Succeeded status requires a Succeeded outcome, and Failed status
    // requires a Failed outcome.

    [Fact]
    public async Task UpdateAsync_WhenJobIsOnMasterWithFailedExecution_ShouldNotThrow()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var job = NewJob(clusterId, JobStatus.OnMaster);
        var execution = NewFailedExecution(clusterId);

        repo.Setup(x => x.UpdateAsync(job, execution)).Returns(Task.CompletedTask);

        var sut = CreateSut(clusterId, repo.Object);

        var act = () => sut.UpdateAsync(job, execution);

        await act.Should().NotThrowAsync();
        repo.Verify(x => x.UpdateAsync(job, execution), Times.Once);
    }

    [Fact]
    public void Update_WhenJobIsOnMasterWithFailedExecution_ShouldNotThrow()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var job = NewJob(clusterId, JobStatus.OnMaster);
        var execution = NewFailedExecution(clusterId);

        repo.Setup(x => x.Update(job, execution));

        var sut = CreateSut(clusterId, repo.Object);

        var act = () => sut.Update(job, execution);

        act.Should().NotThrow();
        repo.Verify(x => x.Update(job, execution), Times.Once);
    }

    [Fact]
    public async Task UpdateAsync_WhenJobIsInBucketWithFailedExecution_ShouldNotThrow()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var job = NewJob(clusterId, JobStatus.InBucket);
        var execution = NewFailedExecution(clusterId);

        repo.Setup(x => x.UpdateAsync(job, execution)).Returns(Task.CompletedTask);

        var sut = CreateSut(clusterId, repo.Object);

        var act = () => sut.UpdateAsync(job, execution);

        await act.Should().NotThrowAsync();
        repo.Verify(x => x.UpdateAsync(job, execution), Times.Once);
    }

    [Fact]
    public async Task UpdateAsync_WhenJobSucceededWithFailedExecution_ShouldThrowArgumentException()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var job = NewJob(clusterId, JobStatus.Succeeded);
        var execution = NewFailedExecution(clusterId);

        var sut = CreateSut(clusterId, repo.Object);

        var act = () => sut.UpdateAsync(job, execution);

        await act.Should().ThrowAsync<ArgumentException>();
    }

    // ── AcquireAndFetchAsync: deadlock handling ─────────────────────────────────────────────────────

    [Fact]
    public async Task AcquireAndFetchAsync_WhenRepositoryThrowsDeadlock_ShouldReturnEmptyList()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var deadlockException = new InvalidOperationException("simulated deadlock");

        repo.Setup(x => x.AcquireAndFetchAsync(It.IsAny<JobQueryCriteria>(), It.IsAny<Guid>(), It.IsAny<DateTime>()))
            .ThrowsAsync(deadlockException);

        var exceptionClassifier = new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Strict);
        exceptionClassifier.Setup(x => x.Classify(deadlockException)).Returns(StorageErrorKind.Deadlock);

        var sut = CreateSut(clusterId, repo.Object, exceptionClassifier.Object);

        var result = await sut.AcquireAndFetchAsync(new JobQueryCriteria(), DateTime.UtcNow);

        result.Should().BeEmpty();
    }

    [Fact]
    public async Task AcquireAndFetchAsync_WhenRepositoryThrowsNonDeadlockException_ShouldPropagate()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var otherException = new InvalidOperationException("not a deadlock");

        repo.Setup(x => x.AcquireAndFetchAsync(It.IsAny<JobQueryCriteria>(), It.IsAny<Guid>(), It.IsAny<DateTime>()))
            .ThrowsAsync(otherException);

        var exceptionClassifier = new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Strict);
        exceptionClassifier.Setup(x => x.Classify(otherException)).Returns((StorageErrorKind?)null);

        var sut = CreateSut(clusterId, repo.Object, exceptionClassifier.Object);

        var act = () => sut.AcquireAndFetchAsync(new JobQueryCriteria(), DateTime.UtcNow);

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    // ── helpers ──────────────────────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task BulkInsertIfNotExistsAsync_WhenSameIdTwice_SendsItOnce()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var job = NewJob(clusterId, JobStatus.OnMaster);
        IList<JobRecord>? sent = null;
        repo.Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<JobRecord>>(), It.IsAny<IList<JobExecutionRecord>>()))
            .Callback<IList<JobRecord>, IList<JobExecutionRecord>>((jobs, _) => sent = jobs)
            .ReturnsAsync(new List<Guid> { job.Id });

        await CreateSut(clusterId, repo.Object).BulkInsertIfNotExistsAsync(new List<JobRecord> { job, job });

        sent!.Select(j => j.Id).Should().Equal(job.Id);
    }

    private static string NewClusterId() => $"c{JobMasterRandomUtil.NewGuid4():N}";

    private static JobMasterClusterConnectionConfig CreateClusterConfig(string clusterId)
        => JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);

    private static MasterJobsService CreateSut(string clusterId, IMasterJobsRepository repo, IClusterStorageExceptionClassifier? exceptionClassifier = null)
        => new(CreateClusterConfig(clusterId), repo, new Mock<IJobMasterLogger>().Object, exceptionClassifier ?? new Mock<IClusterStorageExceptionClassifier>().Object);

    private static JobRecord NewJob(string clusterId, JobStatus status) => new(clusterId)
    {
        Id = JobMasterRandomUtil.NewGuid7(),
        JobDefinitionId = "job-def",
        Status = status.ToRecord(),
        MaxNumberOfRetries = 3,
    };

    private static JobExecutionRecord NewFailedExecution(string clusterId)
    {
        var execution = new JobExecutionRecord { ClusterId = clusterId, Id = JobMasterRandomUtil.NewGuid7(), JobId = JobMasterRandomUtil.NewGuid7() };
        execution.Fail("simulated failure");
        return execution;
    }
}
