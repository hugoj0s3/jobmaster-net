using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Models;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Services.Master;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.UnitTests.Services.Master;

public class MasterJobIntakeServiceTests
{
    [Fact]
    public async Task BulkInsertIfNotExistsAsync_WhenArchiving_ShouldReassignAndCopy_ExecutionsAndLogs_ForNewlyInsertedJobsOnly()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var logsRepo = new Mock<IMasterLogsRepository>(MockBehavior.Strict);
        var clusterConfigService = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        clusterConfigService.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId) { ClusterMode = ClusterMode.Archived }));

        var insertedJob = NewJob(JobStatus.Succeeded);
        var skippedJob = NewJob(JobStatus.Failed);
        var jobs = new List<JobRecord> { insertedJob, skippedJob };

        var executionForInserted = new JobExecutionRecord { ClusterId = "source-cluster", Id = JobMasterRandomUtil.NewGuid7(), JobId = insertedJob.Id };
        var executionForSkipped = new JobExecutionRecord { ClusterId = "source-cluster", Id = JobMasterRandomUtil.NewGuid7(), JobId = skippedJob.Id };
        var executions = new List<JobExecutionRecord> { executionForInserted, executionForSkipped };

        var logForInserted = new LogRecord { ClusterId = "source-cluster", ReferenceId = insertedJob.Id.ToString("N") };
        var logForSkipped = new LogRecord { ClusterId = "source-cluster", ReferenceId = skippedJob.Id.ToString("N") };
        var logs = new List<LogRecord> { logForInserted, logForSkipped };

        repo.Setup(x => x.BulkInsertIfNotExistsAsync(jobs, executions))
            .ReturnsAsync(new List<Guid> { insertedJob.Id });
        repo.Setup(x => x.QueryExistingIdsAsync(It.IsAny<IList<Guid>>()))
            .ReturnsAsync(new List<Guid> { skippedJob.Id });

        IList<LogRecord>? receivedLogs = null;
        logsRepo.Setup(x => x.BulkInsertAsync(It.IsAny<IList<LogRecord>>()))
            .Callback<IList<LogRecord>>(l => receivedLogs = l)
            .Returns(Task.CompletedTask);

        var sut = new MasterJobIntakeService(CreateClusterConfig(clusterId), repo.Object, logsRepo.Object, clusterConfigService.Object);

        await sut.BulkInsertIfNotExistsAsync(jobs, executions, logs);

        foreach (var job in jobs) job.ClusterId.Should().Be(clusterId);
        foreach (var execution in executions) execution.ClusterId.Should().Be(clusterId);

        receivedLogs.Should().ContainSingle(l => l.Id == logForInserted.Id);
        receivedLogs!.Single().ClusterId.Should().Be(clusterId);
    }

    [Fact]
    public async Task BulkInsertIfNotExistsAsync_WhenNoJobsAreNewlyInserted_ShouldNotInsertAnyLogs()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var logsRepo = new Mock<IMasterLogsRepository>(MockBehavior.Strict);
        var clusterConfigService = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        clusterConfigService.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId) { ClusterMode = ClusterMode.Archived }));

        var job = NewJob(JobStatus.Succeeded);
        var jobs = new List<JobRecord> { job };
        var log = new LogRecord { ClusterId = "source-cluster", ReferenceId = job.Id.ToString("N") };

        // Repository reports no jobs actually inserted (all already existed).
        repo.Setup(x => x.BulkInsertIfNotExistsAsync(jobs, It.IsAny<IList<JobExecutionRecord>>()))
            .ReturnsAsync(new List<Guid>());
        repo.Setup(x => x.QueryExistingIdsAsync(It.IsAny<IList<Guid>>()))
            .ReturnsAsync(new List<Guid> { job.Id });

        var sut = new MasterJobIntakeService(CreateClusterConfig(clusterId), repo.Object, logsRepo.Object, clusterConfigService.Object);

        await sut.BulkInsertIfNotExistsAsync(jobs, new List<JobExecutionRecord>(), new List<LogRecord> { log });

        logsRepo.Verify(x => x.BulkInsertAsync(It.IsAny<IList<LogRecord>>()), Times.Never);
    }

    [Fact]
    public async Task BulkInsertIfNotExistsAsync_ShouldReturnInsertedAndExisting_ButNotJobsMissingFromTheTarget()
    {
        // A job neither inserted nor found (e.g. a row RavenDB's per-row fallback failed without throwing)
        // must not be reported as confirmed, or the caller deletes it from the source.
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var logsRepo = new Mock<IMasterLogsRepository>(MockBehavior.Strict);
        var clusterConfigService = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        clusterConfigService.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId) { ClusterMode = ClusterMode.Archived }));

        var insertedJob = NewJob(JobStatus.Succeeded);
        var existingJob = NewJob(JobStatus.Succeeded);
        var missingJob = NewJob(JobStatus.Succeeded);
        var jobs = new List<JobRecord> { insertedJob, existingJob, missingJob };

        repo.Setup(x => x.BulkInsertIfNotExistsAsync(jobs, It.IsAny<IList<JobExecutionRecord>>()))
            .ReturnsAsync(new List<Guid> { insertedJob.Id });
        IList<Guid>? checkedIds = null;
        repo.Setup(x => x.QueryExistingIdsAsync(It.IsAny<IList<Guid>>()))
            .Callback<IList<Guid>>(ids => checkedIds = ids)
            .ReturnsAsync(new List<Guid> { existingJob.Id });

        var sut = new MasterJobIntakeService(CreateClusterConfig(clusterId), repo.Object, logsRepo.Object, clusterConfigService.Object);

        var confirmed = await sut.BulkInsertIfNotExistsAsync(jobs, new List<JobExecutionRecord>(), new List<LogRecord>());

        confirmed.Should().BeEquivalentTo(new[] { insertedJob.Id, existingJob.Id });
        checkedIds.Should().BeEquivalentTo(new[] { existingJob.Id, missingJob.Id });
    }

    [Fact]
    public async Task BulkInsertIfNotExistsAsync_WhenArchivedModeAndJobNotFinal_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var logsRepo = new Mock<IMasterLogsRepository>(MockBehavior.Strict);
        var clusterConfigService = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        clusterConfigService.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId) { ClusterMode = ClusterMode.Archived }));

        var nonFinalJob = NewJob(JobStatus.OnMaster);
        var sut = new MasterJobIntakeService(CreateClusterConfig(clusterId), repo.Object, logsRepo.Object, clusterConfigService.Object);

        var act = () => sut.BulkInsertIfNotExistsAsync(new List<JobRecord> { nonFinalJob }, new List<JobExecutionRecord>(), new List<LogRecord>());

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task BulkInsertIfNotExistsAsync_WhenActiveModeAndJobNotOnMaster_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var repo = new Mock<IMasterJobsRepository>(MockBehavior.Strict);
        var logsRepo = new Mock<IMasterLogsRepository>(MockBehavior.Strict);
        var clusterConfigService = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);
        clusterConfigService.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId) { ClusterMode = ClusterMode.Active }));

        var finalJob = NewJob(JobStatus.Succeeded);
        var sut = new MasterJobIntakeService(CreateClusterConfig(clusterId), repo.Object, logsRepo.Object, clusterConfigService.Object);

        var act = () => sut.BulkInsertIfNotExistsAsync(new List<JobRecord> { finalJob }, new List<JobExecutionRecord>(), new List<LogRecord>());

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    private static string NewClusterId() => $"c{JobMasterRandomUtil.NewGuid4():N}";

    private static JobMasterClusterConnectionConfig CreateClusterConfig(string clusterId)
        => JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);

    private static JobRecord NewJob(JobStatus status) => new("source-cluster")
    {
        Id = JobMasterRandomUtil.NewGuid7(),
        JobDefinitionId = "job-def",
        Status = status.ToRecord(),
    };
}
