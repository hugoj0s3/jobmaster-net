using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.Runners.CleanUpData;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// Unit tests for <see cref="DeleteOldFinalJobsRunner"/>.
/// Covers: skip when no config or TTL is null, lock-contention skip, purging finalized jobs
/// older than the TTL while preserving recent ones, and no-op when nothing is eligible.
/// </summary>
public class DeleteOldFinalJobsRunnerTests
{
    // ── helpers ────────────────────────────────────────────────────────────────

    private static ClusterConfigurationRecord ConfigWithTtl(TimeSpan ttl)
        => ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel("test-cluster") { DataRetentionTtl = ttl });

    // ── OnTickAsync ────────────────────────────────────────────────────────────

    [Fact]
    public async Task OnTickAsync_WhenNoClusterConfig_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        // Config is null by default in FakeClusterConfigService.

        var runner = new DeleteOldFinalJobsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
        f.JobsRepository.Jobs.Should().BeEmpty();
    }

    [Fact]
    public async Task OnTickAsync_WhenDataRetentionTtlIsNull_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel("test-cluster")
        {
            DataRetentionTtl = TimeSpan.Zero,
        });

        var runner = new DeleteOldFinalJobsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
    }

    [Fact]
    public async Task OnTickAsync_WhenLockerTaken_ShouldReturnLocked()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        f.Locker.BlockAllLocks = true;

        // Add a job that would otherwise be purged.
        f.JobsRepository.Jobs.Add(RunnerFixture.FinalizedJob(DateTime.UtcNow.AddDays(-30)));

        var runner = new DeleteOldFinalJobsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Locked);
        f.JobsRepository.Jobs.Should().HaveCount(1); // not deleted
    }

    [Fact]
    public async Task OnTickAsync_WhenFinalJobsOlderThanTtl_ShouldPurgeThem()
    {
        var f = RunnerFixture.Create();
        var ttl = TimeSpan.FromDays(7);
        f.ClusterConfig.Config = ConfigWithTtl(ttl);

        // Two old finalized jobs — both should be purged.
        f.JobsRepository.Jobs.Add(RunnerFixture.FinalizedJob(DateTime.UtcNow.AddDays(-30)));
        f.JobsRepository.Jobs.Add(RunnerFixture.FinalizedJob(DateTime.UtcNow.AddDays(-10)));

        // One recent finalized job — within TTL, should NOT be purged.
        f.JobsRepository.Jobs.Add(RunnerFixture.FinalizedJob(DateTime.UtcNow.AddDays(-1)));

        var runner = new DeleteOldFinalJobsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.JobsRepository.Jobs.Should().HaveCount(1);
        f.JobsRepository.Jobs.Single().FinalizedAt.Should().BeCloseTo(DateTime.UtcNow.AddDays(-1), TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task OnTickAsync_WhenNoJobsToDelete_ShouldReturnSuccess()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        // No jobs at all.

        var runner = new DeleteOldFinalJobsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
    }

    [Fact]
    public async Task OnTickAsync_WhenNoArchiveTarget_ShouldAlsoDeletePurgedJobs_JobExecutionCategoryLogs()
    {
        // No archive target configured -- jobs are purged directly (PurgeFinalizedAsync), but their
        // JobExecution-category logs must still be cleaned up here, since DeleteOldLogsRunner deliberately
        // never touches that category (see DeleteOldLogsRunnerTests).
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));

        var oldJob = RunnerFixture.FinalizedJob(DateTime.UtcNow.AddDays(-30));
        f.JobsRepository.Jobs.Add(oldJob);

        var jobExecutionLog = new LogRecord
        {
            ClusterId = f.ClusterId,
            Id = JobMasterRandomUtil.NewGuid7(),
            Level = JobMasterLogLevel.Error,
            Message = "test",
            Category = JobMasterLogCategory.JobExecution,
            ReferenceId = oldJob.Id.ToString("N"), // matches JobMasterLoggerExtensions' real ReferenceId format
            TimestampUtc = DateTime.UtcNow.AddDays(-30),
        };
        var unrelatedLog = new LogRecord
        {
            ClusterId = f.ClusterId,
            Id = JobMasterRandomUtil.NewGuid7(),
            Level = JobMasterLogLevel.Info,
            Message = "unrelated",
            Category = JobMasterLogCategory.Cluster,
            TimestampUtc = DateTime.UtcNow.AddDays(-30),
        };
        f.LogsRepository.Logs.Add(jobExecutionLog);
        f.LogsRepository.Logs.Add(unrelatedLog);

        var runner = new DeleteOldFinalJobsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.JobsRepository.Jobs.Should().BeEmpty();
        f.LogsRepository.Logs.Should().ContainSingle().Which.Should().Be(unrelatedLog);
    }

    [Fact]
    public async Task OnTickAsync_WhenArchiving_ShouldCopyJobExecutionsAndLogs_ThenPurgeLocally()
    {
        var f = RunnerFixture.Create();
        var archiveClusterId = $"archive-{JobMasterRandomUtil.NewGuid4():N}";
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        f.ClusterConfig.Config.TargetArchivedClusterId = archiveClusterId;

        var oldJob = RunnerFixture.FinalizedJob(DateTime.UtcNow.AddDays(-30));
        f.JobsRepository.Jobs.Add(oldJob);

        var execution = new JobExecutionRecord { ClusterId = f.ClusterId, Id = JobMasterRandomUtil.NewGuid7(), JobId = oldJob.Id };
        f.JobsRepository.JobExecutions.Add(execution);

        var jobExecutionLog = new LogRecord
        {
            ClusterId = f.ClusterId,
            Id = JobMasterRandomUtil.NewGuid7(),
            Level = JobMasterLogLevel.Error,
            Message = "test",
            Category = JobMasterLogCategory.JobExecution,
            ReferenceId = oldJob.Id.ToString("N"), // matches JobMasterLoggerExtensions' real ReferenceId format
            TimestampUtc = DateTime.UtcNow.AddDays(-30),
        };
        f.LogsRepository.Logs.Add(jobExecutionLog);

        IList<JobRecord>? receivedJobs = null;
        IList<JobExecutionRecord>? receivedExecutions = null;
        IList<LogRecord>? receivedLogs = null;

        var intakeService = new Mock<IMasterJobIntakeService>(MockBehavior.Strict);
        intakeService
            .Setup(x => x.BulkInsertIfNotExistsAsync(
                It.IsAny<IList<JobRecord>>(), It.IsAny<IList<JobExecutionRecord>>(), It.IsAny<IList<LogRecord>>()))
            .Callback<IList<JobRecord>, IList<JobExecutionRecord>, IList<LogRecord>>((jobs, executions, logs) =>
            {
                receivedJobs = jobs;
                receivedExecutions = executions;
                receivedLogs = logs;
            })
            .ReturnsAsync((IList<JobRecord> jobs, IList<JobExecutionRecord> _, IList<LogRecord> _) => jobs.Select(j => j.Id).ToList());

        var archiveFactory = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        archiveFactory.SetupGet(x => x.ClusterId).Returns(archiveClusterId);
        archiveFactory.Setup(x => x.GetService<IMasterJobIntakeService>()).Returns(intakeService.Object);
        JobMasterClusterAwareComponentFactories.AddFactory(archiveClusterId, archiveFactory.Object);
        JobMasterClusterConnectionConfig.Create(archiveClusterId, "repo", "conn"); // target's batch size lookup

        var runner = new DeleteOldFinalJobsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);

        receivedJobs.Should().ContainSingle(j => j.Id == oldJob.Id);
        receivedExecutions.Should().ContainSingle(e => e.JobId == oldJob.Id);
        receivedLogs.Should().ContainSingle(l => l.Id == jobExecutionLog.Id);

        f.JobsRepository.Jobs.Should().BeEmpty();
        f.LogsRepository.Logs.Should().BeEmpty();
    }

    [Fact]
    public async Task OnTickAsync_WhenArchiveDoesNotConfirmAJob_ShouldKeepThatJobAndItsLogs()
    {
        // Must never delete from the source what isn't confirmed on the archive: the archive may have failed
        // to save it without throwing (RavenDB's per-row fallback).
        var f = RunnerFixture.Create();
        var archiveClusterId = $"archive-{JobMasterRandomUtil.NewGuid4():N}";
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        f.ClusterConfig.Config.TargetArchivedClusterId = archiveClusterId;

        var confirmedJob = RunnerFixture.FinalizedJob(DateTime.UtcNow.AddDays(-30));
        var unconfirmedJob = RunnerFixture.FinalizedJob(DateTime.UtcNow.AddDays(-30));
        f.JobsRepository.Jobs.Add(confirmedJob);
        f.JobsRepository.Jobs.Add(unconfirmedJob);

        var confirmedLog = JobExecutionLog(f.ClusterId, confirmedJob.Id);
        var unconfirmedLog = JobExecutionLog(f.ClusterId, unconfirmedJob.Id);
        f.LogsRepository.Logs.Add(confirmedLog);
        f.LogsRepository.Logs.Add(unconfirmedLog);

        var intakeService = new Mock<IMasterJobIntakeService>(MockBehavior.Strict);
        intakeService
            .Setup(x => x.BulkInsertIfNotExistsAsync(
                It.IsAny<IList<JobRecord>>(), It.IsAny<IList<JobExecutionRecord>>(), It.IsAny<IList<LogRecord>>()))
            .ReturnsAsync(new List<Guid> { confirmedJob.Id });

        var archiveFactory = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        archiveFactory.SetupGet(x => x.ClusterId).Returns(archiveClusterId);
        archiveFactory.Setup(x => x.GetService<IMasterJobIntakeService>()).Returns(intakeService.Object);
        JobMasterClusterAwareComponentFactories.AddFactory(archiveClusterId, archiveFactory.Object);
        JobMasterClusterConnectionConfig.Create(archiveClusterId, "repo", "conn"); // target's batch size lookup

        var runner = new DeleteOldFinalJobsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.JobsRepository.Jobs.Should().ContainSingle().Which.Id.Should().Be(unconfirmedJob.Id);
        f.LogsRepository.Logs.Should().ContainSingle(l => l.Id == unconfirmedLog.Id);
    }

    [Fact]
    public async Task OnTickAsync_WhenArchiveIsNotConfiguredInThisApp_ShouldKeepEverything()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        f.ClusterConfig.Config.TargetArchivedClusterId = $"archive-{JobMasterRandomUtil.NewGuid4():N}"; // no factory for it

        var oldJob = RunnerFixture.FinalizedJob(DateTime.UtcNow.AddDays(-30));
        f.JobsRepository.Jobs.Add(oldJob);
        f.LogsRepository.Logs.Add(JobExecutionLog(f.ClusterId, oldJob.Id));

        var runner = new DeleteOldFinalJobsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
        f.JobsRepository.Jobs.Should().ContainSingle();
        f.LogsRepository.Logs.Should().ContainSingle();
    }

    private static LogRecord JobExecutionLog(string clusterId, Guid jobId) => new()
    {
        ClusterId = clusterId,
        Id = JobMasterRandomUtil.NewGuid7(),
        Level = JobMasterLogLevel.Error,
        Message = "test",
        Category = JobMasterLogCategory.JobExecution,
        ReferenceId = jobId.ToString("N"),
        TimestampUtc = DateTime.UtcNow.AddDays(-30),
    };
}
