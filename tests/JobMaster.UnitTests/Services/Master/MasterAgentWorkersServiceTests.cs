using JobMaster.Sdk;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Cache;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Models.Hosts;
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
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel.Object, Mock.Of<IJobMasterLogger>()));
        var act = () => sut.DeleteWorker(workerId);
        act.Should().Throw<InvalidOperationException>();

        repo.Verify(x => x.Delete(It.IsAny<string>(), It.IsAny<string>()), Times.Never);
        heartbeat.VerifyAll();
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
