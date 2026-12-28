using JobMaster.Sdk;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Cache;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Services.Master;
using Moq;
using JobMaster.Engine.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.UnitTests.Services.Master;

public class MasterAgentWorkersServiceTests
{
    [Fact]
    public async Task RegisterWorker_WhenGeneratedWorkerIdIsInvalid_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var sentinel = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        var heartbeat = new Mock<IMasterHeartbeatService>(MockBehavior.Loose);
        var repo = new Mock<IMasterGenericRecordRepository>(MockBehavior.Loose);
        var exceptionClassifier = new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Loose);
        var hostService = new Mock<IMasterHostService>(MockBehavior.Loose);

        var sut = new MasterAgentWorkersService(
            clusterConfig,
            sentinel.Object,
            heartbeat.Object,
            repo.Object,
            exceptionClassifier.Object,
            hostService.Object,
            Mock.Of<IMasterSignalService>(),
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel.Object, Mock.Of<IJobMasterLogger>()));

        var act = async () =>
            await sut.RegisterWorkerAsync("agent", "invalid name", workerLane: null, mode: AgentWorkerRecordMode.Full, parallelismFactor: 1);
        await act.Should().ThrowAsync<ArgumentException>().WithParameterName("workerName");

        repo.Verify(x => x.Insert(It.IsAny<GenericRecordEntry>()), Times.Never);
    }

    [Fact]
    public async Task RegisterWorker_ShouldInsert_AndNotifySentinel()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var sentinel = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        var heartbeat = new Mock<IMasterHeartbeatService>(MockBehavior.Loose);
        var repo = new Mock<IMasterGenericRecordRepository>(MockBehavior.Loose);
        var exceptionClassifier = new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Loose);
        var hostService = new Mock<IMasterHostService>(MockBehavior.Strict);

        var expectedSentinelKey = JobMasterSentinelKeys.For(clusterId).AgentsAndWorkers();
        sentinel.Setup(x => x.NotifyChanges(expectedSentinelKey));

        // Host registration is now part of worker registration
        hostService
            .Setup(x => x.RegisterNewHostAsync())
            .ReturnsAsync(NewHost(clusterId, "test-host"));

        // RegisterWorkerAsync returns the worker record, which resolves the
        // worker's last heartbeat as part of the conversion.
        heartbeat
            .Setup(x => x.GetLastHeartbeats(It.IsAny<ResourceHeartbeatType>(), It.IsAny<IList<string>>()))
            .Returns(new Dictionary<string, DateTime?>());

        GenericRecordEntry? inserted = null;
        repo.Setup(x => x.InsertAsync(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => inserted = e)
            .Returns(Task.CompletedTask);

        var sut = new MasterAgentWorkersService(
            clusterConfig,
            sentinel.Object,
            heartbeat.Object,
            repo.Object,
            exceptionClassifier.Object,
            hostService.Object,
            Mock.Of<IMasterSignalService>(),
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel.Object, Mock.Of<IJobMasterLogger>()));

        var agentWorker = await sut.RegisterWorkerAsync(
            $"{clusterId}:agent",
            "worker",
            workerLane: "lane",
            mode: AgentWorkerRecordMode.Full,
            parallelismFactor: 1);

        agentWorker.Id.Should().NotBeNullOrWhiteSpace();

        inserted.Should().NotBeNull();
        inserted!.GroupId.Should().Be(MasterGenericRecordGroupIds.AgentWorker);
        inserted.EntryId.Should().Be(agentWorker.Id);

        sentinel.VerifyAll();
        repo.Verify(x => x.InsertAsync(It.IsAny<GenericRecordEntry>()), Times.Once);
        hostService.Verify(x => x.RegisterNewHostAsync(), Times.Once);
    }

    [Fact]
    public async Task RegisterWorker_WithNullAgentConnectionId_ShouldPersistNull_AndNoHeartbeat()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var sentinel = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        var heartbeat = new Mock<IMasterHeartbeatService>(MockBehavior.Loose);
        var repo = new Mock<IMasterGenericRecordRepository>(MockBehavior.Loose);
        var exceptionClassifier = new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Loose);
        var hostService = new Mock<IMasterHostService>(MockBehavior.Loose);

        hostService
            .Setup(x => x.RegisterNewHostAsync())
            .ReturnsAsync(NewHost(clusterId, "test-host"));

        heartbeat
            .Setup(x => x.GetLastHeartbeats(It.IsAny<ResourceHeartbeatType>(), It.IsAny<IList<string>>()))
            .Returns(new Dictionary<string, DateTime?>());

        GenericRecordEntry? inserted = null;
        repo.Setup(x => x.InsertAsync(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => inserted = e)
            .Returns(Task.CompletedTask);

        var sut = new MasterAgentWorkersService(
            clusterConfig,
            sentinel.Object,
            heartbeat.Object,
            repo.Object,
            exceptionClassifier.Object,
            hostService.Object,
            Mock.Of<IMasterSignalService>(),
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel.Object, Mock.Of<IJobMasterLogger>()));

        // Coordinators register without an AgentConnectionId.
        var agentWorker = await sut.RegisterWorkerAsync(
            null,
            "coordinator",
            workerLane: null,
            mode: AgentWorkerRecordMode.Coordinator,
            parallelismFactor: 1);

        agentWorker.Id.Should().NotBeNullOrWhiteSpace();
        inserted.Should().NotBeNull();
        inserted!.Values[nameof(AgentWorkerRecord.AgentConnectionId)].Should().BeNull();
        // Filled in on every read, never stored ([GenericRecordIgnore]).
        inserted.Values.Should().NotContainKey(nameof(AgentWorkerRecord.LastHeartbeat));
    }

    [Fact]
    public void GetWorker_WithEmptyPersistedAgentConnectionId_ShouldReturnModelWithNullAgentConnectionId()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var sentinel = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        var heartbeat = new Mock<IMasterHeartbeatService>(MockBehavior.Loose);
        var repo = new Mock<IMasterGenericRecordRepository>(MockBehavior.Loose);
        var exceptionClassifier = new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Loose);
        var hostService = new Mock<IMasterHostService>(MockBehavior.Loose);

        var workerId = "coordinator-1";
        var entry = GenericRecordEntries.Create(
            clusterId,
            MasterGenericRecordGroupIds.AgentWorker,
            workerId,
            new AgentWorkerRecordDto
            {
                ClusterId = clusterId,
                Id = workerId,
                AgentConnectionId = string.Empty, // Coordinator workers have no connection.
                Name = "coordinator",
                CreatedAt = DateTime.UtcNow,
                Mode = AgentWorkerMode.Coordinator,
                WorkerLane = null,
                HostId = $"{clusterId}:testhost:instance123",
                HostDisplayName = "testhost"
            });

        repo.Setup(x => x.QueryAsync(MasterGenericRecordGroupIds.AgentWorker, null))
            .ReturnsAsync(new List<GenericRecordEntry> { entry });

        heartbeat.Setup(x => x.GetLastHeartbeats(ResourceHeartbeatType.AgentWorker,
                It.Is<IList<string>>(ids => ids.Count == 1 && ids[0] == workerId)))
            .Returns(new Dictionary<string, DateTime?> { [workerId] = DateTime.UtcNow });

        var sut = new MasterAgentWorkersService(
            clusterConfig,
            sentinel.Object,
            heartbeat.Object,
            repo.Object,
            exceptionClassifier.Object,
            hostService.Object,
            Mock.Of<IMasterSignalService>(),
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel.Object, Mock.Of<IJobMasterLogger>()));

        var model = sut.GetWorker(workerId);

        model.Should().NotBeNull();
        model!.AgentConnectionId.Should().BeNull();
        model.Mode.Should().Be(AgentWorkerRecordMode.Coordinator);
    }

    [Fact]
    public void DeleteWorker_WhenWorkerDoesNotExist_ShouldDoNothing()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var sentinel = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        var heartbeat = new Mock<IMasterHeartbeatService>(MockBehavior.Loose);
        var repo = new Mock<IMasterGenericRecordRepository>(MockBehavior.Loose);
        var exceptionClassifier = new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Loose);
        var hostService = new Mock<IMasterHostService>(MockBehavior.Loose);

        repo.Setup(x => x.QueryAsync(MasterGenericRecordGroupIds.AgentWorker, null))
            .ReturnsAsync(new List<GenericRecordEntry>());

        var sut = new MasterAgentWorkersService(
            clusterConfig,
            sentinel.Object,
            heartbeat.Object,
            repo.Object,
            exceptionClassifier.Object,
            hostService.Object,
            Mock.Of<IMasterSignalService>(),
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel.Object, Mock.Of<IJobMasterLogger>()));

        sut.DeleteWorker("missing");

        repo.Verify(x => x.Delete(It.IsAny<string>(), It.IsAny<string>()), Times.Never);
    }

    [Fact]
    public void DeleteWorker_WhenWorkerIsAlive_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var sentinel = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        var heartbeat = new Mock<IMasterHeartbeatService>(MockBehavior.Loose);
        var repo = new Mock<IMasterGenericRecordRepository>(MockBehavior.Loose);
        var exceptionClassifier = new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Loose);
        var hostService = new Mock<IMasterHostService>(MockBehavior.Loose);

        var createdAt = DateTime.UtcNow.AddHours(-1);
        var workerId = "w1";

        var entry = GenericRecordEntries.Create(
            clusterId,
            MasterGenericRecordGroupIds.AgentWorker,
            workerId,
            new AgentWorkerRecordDto
            {
                ClusterId = clusterId,
                Id = workerId,
                AgentConnectionId = $"{clusterId}:agent",
                Name = "worker",
                CreatedAt = createdAt,
                Mode = AgentWorkerMode.Full,
                WorkerLane = null,
                HostId = $"{clusterId}:testhost:instance123",
                HostDisplayName = "testhost"
            });

        repo.Setup(x => x.QueryAsync(MasterGenericRecordGroupIds.AgentWorker, null))
            .ReturnsAsync(new List<GenericRecordEntry> { entry });

        heartbeat.Setup(x => x.GetLastHeartbeats(ResourceHeartbeatType.AgentWorker,
                It.Is<IList<string>>(ids => ids.Count == 1 && ids[0] == workerId)))
            .Returns(new Dictionary<string, DateTime?> { [workerId] = DateTime.UtcNow });

        var sut = new MasterAgentWorkersService(
            clusterConfig,
            sentinel.Object,
            heartbeat.Object,
            repo.Object,
            exceptionClassifier.Object,
            hostService.Object,
            Mock.Of<IMasterSignalService>(),
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel.Object, Mock.Of<IJobMasterLogger>()));
        var act = () => sut.DeleteWorker(workerId);
        act.Should().Throw<InvalidOperationException>();

        repo.Verify(x => x.Delete(It.IsAny<string>(), It.IsAny<string>()), Times.Never);
        heartbeat.VerifyAll();
    }

    [Fact]
    public async Task TryStop_WhenTheWorkerIsNotFound_ReturnsNotFound_WithoutASignal()
    {
        var (sut, signals) = NewSutWithWorker("w1", lastHeartbeat: DateTime.UtcNow);

        var graceful = await sut.TryStopGracefullyAsync("missing");
        var immediate = await sut.TryStopImmediatelyAsync("missing");

        graceful.Should().Be(WorkerStopResult.NotFound);
        immediate.Should().Be(WorkerStopResult.NotFound);
        signals.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task TryStop_WhenTheWorkerIsNotAlive_ReturnsNotAccepted_WithoutASignal()
    {
        var (sut, signals) = NewSutWithWorker("w1", lastHeartbeat: DateTime.UtcNow.AddMinutes(-10));

        var graceful = await sut.TryStopGracefullyAsync("w1");
        var immediate = await sut.TryStopImmediatelyAsync("w1");

        graceful.Should().Be(WorkerStopResult.NotAccepted);
        immediate.Should().Be(WorkerStopResult.NotAccepted);
        signals.VerifyNoOtherCalls();
    }

    [Theory]
    [InlineData(20, 20, true)]
    [InlineData(null, 15, true)] // no period: DefaultGracefulStopPeriod
    [InlineData(20, 20, false)] // a graceful stop already pending: the stop is already requested
    public async Task TryStopGracefullyAsync_WhenAlive_SendsThePeriod_AndReturnsAccepted(int? periodMinutes, int sentMinutes, bool saved)
    {
        var (sut, signals) = NewSutWithWorker("w1", lastHeartbeat: DateTime.UtcNow);
        var sentPeriod = TimeSpan.FromMinutes(sentMinutes);
        var expectedData = WorkerStopSignals.GracefulStopData(sentPeriod);
        signals
            .Setup(x => x.SendAsync(SignalType.WorkerGracefulStop, "w1", It.Is<IDictionary<string, string>>(d =>
                d[WorkerStopSignals.GracefulStopPeriodKey] == expectedData[WorkerStopSignals.GracefulStopPeriodKey])))
            .ReturnsAsync(saved)
            .Verifiable();
        TimeSpan? period = periodMinutes.HasValue ? TimeSpan.FromMinutes(periodMinutes.Value) : null;

        var result = await sut.TryStopGracefullyAsync("w1", period);

        result.Should().Be(WorkerStopResult.Accepted);
        signals.Verify();
    }

    [Fact]
    public async Task TryStopGracefullyAsync_WithAPeriodUnderTheMinimum_Throws_WithoutASignal()
    {
        var (sut, signals) = NewSutWithWorker("w1", lastHeartbeat: DateTime.UtcNow);
        var period = JobMasterConstants.MinGracefulStopPeriod - TimeSpan.FromSeconds(1);

        var act = () => sut.TryStopGracefullyAsync("w1", period);

        await act.Should().ThrowAsync<ArgumentException>().WithParameterName("period");
        signals.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task TryStopImmediatelyAsync_WhenAlive_SendsTheSignal_AndReturnsAccepted()
    {
        var (sut, signals) = NewSutWithWorker("w1", lastHeartbeat: DateTime.UtcNow);
        signals
            .Setup(x => x.SendAsync(SignalType.WorkerImmediateStop, "w1", null))
            .ReturnsAsync(true)
            .Verifiable();

        var result = await sut.TryStopImmediatelyAsync("w1");

        result.Should().Be(WorkerStopResult.Accepted);
        signals.Verify();
    }

    [Fact]
    public async Task MarkStoppingAsync_SavesSinceAndPeriod_AfterTheNotify()
    {
        var calls = new List<string>();
        var (sut, repo, sentinel, entry) = NewSutForMark(stoppingSince: null, stopGracePeriod: null);
        sentinel.Setup(x => x.NotifyChanges(It.IsAny<string>())).Callback(() => calls.Add("notify"));
        GenericRecordEntry? saved = null;
        repo.Setup(x => x.UpsertAsync(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => { saved = e; calls.Add("upsert"); })
            .Returns(Task.CompletedTask);

        await sut.MarkStoppingAsync(entry.EntryId, TimeSpan.FromMinutes(15));

        calls.Should().Equal("notify", "upsert");
        var worker = saved!.ToObject<AgentWorkerRecord>();
        worker.Id.Should().Be(entry.EntryId);
        worker.Name.Should().Be("worker");
        worker.StoppingSince.Should().BeCloseTo(DateTime.UtcNow, TimeSpan.FromSeconds(10));
        worker.StopGracePeriod.Should().Be(TimeSpan.FromMinutes(15));
    }

    [Fact]
    public async Task MarkStoppingAsync_ImmediateDuringGraceful_KeepsSince_AndCutsThePeriodToNow()
    {
        var since = DateTime.UtcNow.AddMinutes(-3);
        var (sut, repo, _, entry) = NewSutForMark(stoppingSince: since, stopGracePeriod: TimeSpan.FromMinutes(15));
        GenericRecordEntry? saved = null;
        repo.Setup(x => x.UpsertAsync(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => saved = e)
            .Returns(Task.CompletedTask);

        await sut.MarkStoppingAsync(entry.EntryId, TimeSpan.Zero);

        var worker = saved!.ToObject<AgentWorkerRecord>();
        worker.StoppingSince.Should().BeCloseTo(since, TimeSpan.FromMilliseconds(1));
        worker.StopGracePeriod.Should().BeCloseTo(TimeSpan.FromMinutes(3), TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task MarkStoppingAsync_WhenTheCurrentStopEndsFirst_OrTheWorkerIsMissing_SavesNothing()
    {
        var (sut, repo, _, entry) = NewSutForMark(stoppingSince: DateTime.UtcNow.AddSeconds(-2), stopGracePeriod: TimeSpan.Zero);

        await sut.MarkStoppingAsync(entry.EntryId, TimeSpan.FromMinutes(15)); // graceful after immediate
        await sut.MarkStoppingAsync("missing", TimeSpan.FromMinutes(15));

        repo.Verify(x => x.UpsertAsync(It.IsAny<GenericRecordEntry>()), Times.Never);
    }

    private static (MasterAgentWorkersService Sut, Mock<IMasterGenericRecordRepository> Repo, Mock<IMasterChangesSentinelService> Sentinel, GenericRecordEntry Entry)
        NewSutForMark(DateTime? stoppingSince, TimeSpan? stopGracePeriod)
    {
        var clusterId = NewClusterId();
        var sentinel = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        var repo = new Mock<IMasterGenericRecordRepository>(MockBehavior.Loose);
        var worker = new AgentWorkerRecord
        {
            ClusterId = clusterId,
            Id = "w1",
            Name = "worker",
            AgentConnectionId = $"{clusterId}:agent",
            CreatedAt = DateTime.UtcNow.AddHours(-1),
            HostId = $"{clusterId}:testhost:instance123",
            HostDisplayName = "testhost",
            StoppingSince = stoppingSince,
            StopGracePeriod = stopGracePeriod,
        };
        var entry = GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.AgentWorker, worker.Id, worker);
        repo.Setup(x => x.GetAsync(MasterGenericRecordGroupIds.AgentWorker, worker.Id, false)).ReturnsAsync(entry);

        var sut = new MasterAgentWorkersService(
            CreateClusterConfig(clusterId),
            sentinel.Object,
            new Mock<IMasterHeartbeatService>(MockBehavior.Loose).Object,
            repo.Object,
            new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Loose).Object,
            new Mock<IMasterHostService>(MockBehavior.Loose).Object,
            Mock.Of<IMasterSignalService>(),
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel.Object, Mock.Of<IJobMasterLogger>()));
        return (sut, repo, sentinel, entry);
    }

    // One worker created an hour ago, its last heartbeat at lastHeartbeat.
    private static (MasterAgentWorkersService Sut, Mock<IMasterSignalService> Signals) NewSutWithWorker(string workerId, DateTime lastHeartbeat)
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        var sentinel = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        var heartbeat = new Mock<IMasterHeartbeatService>(MockBehavior.Loose);
        var repo = new Mock<IMasterGenericRecordRepository>(MockBehavior.Loose);
        var signals = new Mock<IMasterSignalService>(MockBehavior.Strict);

        var entry = GenericRecordEntries.Create(
            clusterId,
            MasterGenericRecordGroupIds.AgentWorker,
            workerId,
            new AgentWorkerRecordDto
            {
                ClusterId = clusterId,
                Id = workerId,
                AgentConnectionId = $"{clusterId}:agent",
                Name = "worker",
                CreatedAt = DateTime.UtcNow.AddHours(-1),
                Mode = AgentWorkerMode.Full,
                HostId = $"{clusterId}:testhost:instance123",
                HostDisplayName = "testhost",
            });
        repo.Setup(x => x.QueryAsync(MasterGenericRecordGroupIds.AgentWorker, null))
            .ReturnsAsync(new List<GenericRecordEntry> { entry });
        heartbeat.Setup(x => x.GetLastHeartbeats(ResourceHeartbeatType.AgentWorker, It.IsAny<IList<string>>()))
            .Returns(new Dictionary<string, DateTime?> { [workerId] = lastHeartbeat });

        var sut = new MasterAgentWorkersService(
            clusterConfig,
            sentinel.Object,
            heartbeat.Object,
            repo.Object,
            new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Loose).Object,
            new Mock<IMasterHostService>(MockBehavior.Loose).Object,
            signals.Object,
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel.Object, Mock.Of<IJobMasterLogger>()));
        return (sut, signals);
    }

    private sealed class AgentWorkerRecordDto
    {
        public string ClusterId { get; set; } = string.Empty;
        public string Id { get; set; } = string.Empty;
        public string AgentConnectionId { get; set; } = string.Empty;
        public string Name { get; set; } = string.Empty;
        public DateTime CreatedAt { get; set; }
        public AgentWorkerMode Mode { get; set; }
        public string? WorkerLane { get; set; }
        public string HostId { get; set; } = string.Empty;
        public string HostDisplayName { get; set; } = string.Empty;
    }

    private static string NewClusterId() => $"c{JobMasterRandomUtil.NewGuid4():N}";

    private static JobMasterClusterConnectionConfig CreateClusterConfig(string clusterId)
        => JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);

    private static HostRecord NewHost(string clusterId, string hostName)
    {
        var hostId = new HostIdRecord(clusterId, hostName);
        return new HostRecord { ClusterId = clusterId, Id = hostId.IdValue, HostDisplayName = hostId.HostDisplayName };
    }
}
