using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.Runners.CleanUpData;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// Unit tests for <see cref="DeleteOldInactiveRecurringSchedulesRunner"/>.
/// Covers: skip when no config or TTL is null, lock-contention skip, purging terminated
/// schedules older than the TTL while preserving active and recently terminated ones.
/// </summary>
public class DeleteOldInactiveRecurringSchedulesRunnerTests
{
    // ── helpers ────────────────────────────────────────────────────────────────

    private static ClusterConfigurationRecord ConfigWithTtl(TimeSpan ttl)
        => ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel("test-cluster") { DataRetentionTtl = ttl });

    private static RecurringScheduleRecord TerminatedSchedule(DateTime terminatedAt)
        => new()
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            TerminatedAt = terminatedAt,
        };

    private static RecurringScheduleRecord ActiveSchedule()
        => new()
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            TerminatedAt = null,
        };

    // ── OnTickAsync ────────────────────────────────────────────────────────────

    [Fact]
    public async Task OnTickAsync_WhenNoClusterConfig_ShouldReturnSkipped()
    {
        var f = RunnerFixture.Create();
        // Config is null by default.

        var runner = new DeleteOldInactiveRecurringSchedulesRunner(f.Worker.Object);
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

        var runner = new DeleteOldInactiveRecurringSchedulesRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
    }

    [Fact]
    public async Task OnTickAsync_WhenLockerTaken_ShouldReturnLocked()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        f.Locker.BlockAllLocks = true;
        f.RecurringSchedules.Schedules.Add(TerminatedSchedule(DateTime.UtcNow.AddDays(-30)));

        var runner = new DeleteOldInactiveRecurringSchedulesRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Locked);
        f.RecurringSchedules.Schedules.Should().HaveCount(1); // not deleted
    }

    [Fact]
    public async Task OnTickAsync_WhenTerminatedSchedulesOlderThanTtl_ShouldPurgeThem()
    {
        var f = RunnerFixture.Create();
        var ttl = TimeSpan.FromDays(7);
        f.ClusterConfig.Config = ConfigWithTtl(ttl);

        // Two old terminated schedules — should be purged.
        f.RecurringSchedules.Schedules.Add(TerminatedSchedule(DateTime.UtcNow.AddDays(-30)));
        f.RecurringSchedules.Schedules.Add(TerminatedSchedule(DateTime.UtcNow.AddDays(-10)));

        // One active schedule — should NOT be purged.
        f.RecurringSchedules.Schedules.Add(ActiveSchedule());

        // One recently terminated schedule — within TTL, should NOT be purged.
        f.RecurringSchedules.Schedules.Add(TerminatedSchedule(DateTime.UtcNow.AddDays(-1)));

        var runner = new DeleteOldInactiveRecurringSchedulesRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.RecurringSchedules.Schedules.Should().HaveCount(2); // active + recently terminated
        f.RecurringSchedules.Schedules.Should().NotContain(s =>
            s.TerminatedAt.HasValue && s.TerminatedAt.Value < DateTime.UtcNow.AddDays(-7));
    }

    [Fact]
    public async Task OnTickAsync_WhenNoSchedulesToDelete_ShouldReturnSuccess()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        f.RecurringSchedules.Schedules.Add(ActiveSchedule());

        var runner = new DeleteOldInactiveRecurringSchedulesRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.RecurringSchedules.Schedules.Should().HaveCount(1);
    }

    [Fact]
    public async Task OnTickAsync_WhenArchiveIsNotConfiguredInThisApp_ShouldKeepEverything()
    {
        var f = RunnerFixture.Create();
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        f.ClusterConfig.Config.TargetArchivedClusterId = $"archive-{JobMasterRandomUtil.NewGuid4():N}"; // no factory for it
        f.RecurringSchedules.Schedules.Add(TerminatedSchedule(DateTime.UtcNow.AddDays(-30)));

        var runner = new DeleteOldInactiveRecurringSchedulesRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Skipped);
        f.RecurringSchedules.Schedules.Should().ContainSingle();
    }

    [Fact]
    public async Task OnTickAsync_WhenArchiveDoesNotConfirmASchedule_ShouldKeepThatSchedule()
    {
        // Must never delete from the source what isn't confirmed on the archive.
        var f = RunnerFixture.Create();
        var archiveClusterId = $"archive-{JobMasterRandomUtil.NewGuid4():N}";
        f.ClusterConfig.Config = ConfigWithTtl(TimeSpan.FromDays(7));
        f.ClusterConfig.Config.TargetArchivedClusterId = archiveClusterId;

        var confirmed = TerminatedSchedule(DateTime.UtcNow.AddDays(-30));
        var unconfirmed = TerminatedSchedule(DateTime.UtcNow.AddDays(-30));
        f.RecurringSchedules.Schedules.Add(confirmed);
        f.RecurringSchedules.Schedules.Add(unconfirmed);

        var intakeService = new Mock<IMasterRecurringScheduleIntakeService>(MockBehavior.Strict);
        intakeService
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<RecurringScheduleRecord>>()))
            .ReturnsAsync(new List<Guid> { confirmed.Id });

        var archiveFactory = new Mock<IJobMasterClusterAwareComponentFactory>(MockBehavior.Strict);
        archiveFactory.SetupGet(x => x.ClusterId).Returns(archiveClusterId);
        archiveFactory.Setup(x => x.GetService<IMasterRecurringScheduleIntakeService>()).Returns(intakeService.Object);
        JobMasterClusterAwareComponentFactories.AddFactory(archiveClusterId, archiveFactory.Object);
        JobMasterClusterConnectionConfig.Create(archiveClusterId, "repo", "conn"); // target's batch size lookup

        var runner = new DeleteOldInactiveRecurringSchedulesRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.RecurringSchedules.Schedules.Should().ContainSingle().Which.Id.Should().Be(unconfirmed.Id);
    }
}
