using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Runners;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Background.Runners.CleanUpData;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// Unit tests for <see cref="DeleteOldLogsRunner"/>.
/// Covers: skip when no config or TTL is null, lock-contention skip, deleting log records
/// older than the TTL while preserving recent ones, and no-op when nothing is eligible.
/// </summary>
public class DeleteOldLogsRunnerTests
{
    // ── helpers ────────────────────────────────────────────────────────────────

    private static ClusterConfigurationRecord ConfigWithTtl(TimeSpan ttl)
        => ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel("test-cluster") { DataRetentionTtl = ttl });

    private static LogRecord LogRecord(string clusterId, DateTime timestampUtc, JobMasterLogCategory? category = null)
        => new LogRecord
        {
            ClusterId = clusterId,
            Id = JobMasterRandomUtil.NewGuid7(),
            Level = JobMasterLogLevel.Info,
            Message = "test",
            Category = category,
            TimestampUtc = timestampUtc,
        };

    // ── OnTickAsync ────────────────────────────────────────────────────────────

    [Fact]
    public async Task OnTickAsync_WhenNoClusterConfig_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        // Config is null by default.

        var runner = new DeleteOldLogsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
    }

    [Fact]
    public async Task OnTickAsync_WhenDataRetentionTtlIsNull_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel("test-cluster")
        {
            DataRetentionTtl = TimeSpan.Zero,
        });

        var runner = new DeleteOldLogsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
    }

    [Fact]
    public async Task OnTickAsync_WhenLockerTaken_ShouldReturnLocked()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        f.Locker.BlockAllLocks = true;
        f.LogsRepository.Logs.Add(LogRecord(f.ClusterId, DateTime.UtcNow.AddDays(-30)));

        var runner = new DeleteOldLogsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Locked);
        f.LogsRepository.Logs.Should().HaveCount(1); // not deleted
    }

    [Fact]
    public async Task OnTickAsync_WhenLogRecordsOlderThanTtl_ShouldDeleteThem()
    {
        var f = RunnerFixture.Create();
        var ttl = TimeSpan.FromDays(7);
        f.ClusterConfig.Config = ConfigWithTtl(ttl);

        // Two old log records — should be deleted.
        f.LogsRepository.Logs.Add(LogRecord(f.ClusterId, DateTime.UtcNow.AddDays(-30)));
        f.LogsRepository.Logs.Add(LogRecord(f.ClusterId, DateTime.UtcNow.AddDays(-10)));

        // One recent log record — within TTL, should NOT be deleted.
        f.LogsRepository.Logs.Add(LogRecord(f.ClusterId, DateTime.UtcNow.AddDays(-1)));

        var runner = new DeleteOldLogsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.LogsRepository.Logs.Should().HaveCount(1);
        f.LogsRepository.Logs.Single().TimestampUtc
            .Should().BeCloseTo(DateTime.UtcNow.AddDays(-1), TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task OnTickAsync_WhenArchivingConfigured_ShouldNeverDelete_JobExecutionCategoryLogs()
    {
        // Locks in the race fix with DeleteOldFinalJobsRunner: when archiving is configured, this
        // category's lifecycle is owned by that runner instead (tied to when its parent job is
        // archived/purged), so this blanket timestamp purge must never touch it, no matter how old --
        // deleting it here first would permanently lose it before it could ever be archived.
        var f = RunnerFixture.Create();
        var ttl = TimeSpan.FromDays(7);
        f.ClusterConfig.Config = ConfigWithTtl(ttl);
        f.ClusterConfig.Config.TargetArchivedClusterId = "archive-cluster";

        var oldJobExecutionLog = LogRecord(f.ClusterId, DateTime.UtcNow.AddDays(-30), JobMasterLogCategory.JobExecution);
        var oldOtherLog = LogRecord(f.ClusterId, DateTime.UtcNow.AddDays(-30), JobMasterLogCategory.Job);
        f.LogsRepository.Logs.Add(oldJobExecutionLog);
        f.LogsRepository.Logs.Add(oldOtherLog);

        var runner = new DeleteOldLogsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.LogsRepository.Logs.Should().ContainSingle().Which.Should().Be(oldJobExecutionLog);
    }

    [Fact]
    public async Task OnTickAsync_WhenNoArchivingConfigured_ShouldDelete_JobExecutionCategoryLogsToo()
    {
        // With no archive target, DeleteOldFinalJobsRunner deletes a purged job's JobExecution-category
        // logs locally anyway once that job is purged -- so there's no archive to race, and excluding the
        // category here would just mean it's never cleaned up promptly (or at all, for a job stuck
        // retrying forever). It should be treated like any other category in that case.
        var f = RunnerFixture.Create();
        var ttl = TimeSpan.FromDays(7);
        f.ClusterConfig.Config = ConfigWithTtl(ttl);
        // TargetArchivedClusterId left unset.

        var oldJobExecutionLog = LogRecord(f.ClusterId, DateTime.UtcNow.AddDays(-30), JobMasterLogCategory.JobExecution);
        var oldOtherLog = LogRecord(f.ClusterId, DateTime.UtcNow.AddDays(-30), JobMasterLogCategory.Job);
        f.LogsRepository.Logs.Add(oldJobExecutionLog);
        f.LogsRepository.Logs.Add(oldOtherLog);

        var runner = new DeleteOldLogsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.LogsRepository.Logs.Should().BeEmpty();
    }

    [Fact]
    public async Task OnTickAsync_WhenNoRecordsToDelete_ShouldReturnSuccess()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        // No records at all.

        var runner = new DeleteOldLogsRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
    }
}
