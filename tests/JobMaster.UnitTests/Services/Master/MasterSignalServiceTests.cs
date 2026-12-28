using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Cache;
using JobMaster.Engine.Services.Master;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk.Services;
using JobMaster.Sdk.Utils;
using Moq;

namespace JobMaster.UnitTests.Services.Master;

/// <summary>
/// <see cref="MasterSignalService"/> against an in-memory repository, with the real cache and change sentinel. A
/// "new reader" is another service instance on the same cache: like another process, or this one at its next check,
/// it finds the cached list older than the sentinel and reloads.
/// </summary>
public class MasterSignalServiceTests : IDisposable
{
    private readonly string clusterId = $"c{JobMasterRandomUtil.NewGuid4():N}";
    private readonly JobMasterClusterConnectionConfig clusterConfig;
    private readonly Dictionary<string, GenericRecordEntry> store = new();
    private readonly Mock<IMasterGenericRecordRepository> repo = new(MockBehavior.Loose);
    private readonly JobMasterInMemoryCache cache = new();
    private readonly MasterChangesSentinelService sentinel;
    private readonly List<SentinelRefreshedSnapshotFactory> factories = new();

    public MasterSignalServiceTests()
    {
        clusterConfig = JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);

        repo.Setup(x => x.UpsertAsync(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => store[Key(e.GroupId, e.EntryId)] = e)
            .Returns(Task.CompletedTask);
        repo.Setup(x => x.InsertAsync(It.IsAny<GenericRecordEntry>()))
            .Returns<GenericRecordEntry>(e =>
            {
                var key = Key(e.GroupId, e.EntryId);
                if (store.ContainsKey(key)) throw new StorageDuplicateException(Guid.Empty, "Generic record");
                store[key] = e;
                return Task.CompletedTask;
            });
        repo.Setup(x => x.GetAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<bool>()))
            .ReturnsAsync((string groupId, string id, bool _) => store.TryGetValue(Key(groupId, id), out var e) ? e : null);
        repo.Setup(x => x.Insert(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e =>
            {
                var key = Key(e.GroupId, e.EntryId);
                if (store.ContainsKey(key)) throw new StorageDuplicateException(Guid.Empty, "Generic record");
                store[key] = e;
            });
        repo.Setup(x => x.Upsert(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => store[Key(e.GroupId, e.EntryId)] = e);
        repo.Setup(x => x.DeleteAsync(It.IsAny<string>(), It.IsAny<string>()))
            .Callback<string, string>((groupId, id) => store.Remove(Key(groupId, id)))
            .Returns(Task.CompletedTask);
        repo.Setup(x => x.Delete(It.IsAny<string>(), It.IsAny<string>()))
            .Callback<string, string>((groupId, id) => store.Remove(Key(groupId, id)));
        repo.Setup(x => x.QueryAsync(It.IsAny<string>(), null))
            .ReturnsAsync((string groupId, GenericRecordQueryCriteria? _) =>
                store.Values.Where(v => v.GroupId == groupId).ToList());
        repo.Setup(x => x.Get(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<bool>()))
            .Returns((string groupId, string id, bool _) => store.TryGetValue(Key(groupId, id), out var e) ? e : null);

        sentinel = new MasterChangesSentinelService(clusterConfig, cache, repo.Object);
    }

    public void Dispose()
    {
        foreach (var factory in factories)
        {
            factory.Dispose();
        }
    }

    [Fact]
    public async Task SendAsync_ThenGetAsync_ReturnsTheSignal_AllOrByIds()
    {
        var sut = NewService();
        (await sut.SendAsync(SignalType.JobAbort, "job1", Data(("ScheduledAt", "2026-12-25T10:00:00Z")))).Should().BeTrue();
        (await sut.SendAsync(SignalType.JobAbort, "job2")).Should().BeTrue();

        var reader = NewService();
        var all = await reader.GetAsync(SignalType.JobAbort);
        var one = await reader.GetAsync(SignalType.JobAbort, "job1", "missing");

        all.Select(x => x.ResourceId).Should().BeEquivalentTo("job1", "job2");
        one.Should().ContainSingle();
        one[0].ResourceId.Should().Be("job1");
        one[0].Type.Should().Be(SignalType.JobAbort);
        one[0].ClusterId.Should().Be(clusterId);
        one[0].Data.Should().Equal(new Dictionary<string, string> { ["ScheduledAt"] = "2026-12-25T10:00:00Z" });
        one[0].SentAt.Should().BeCloseTo(DateTime.UtcNow, TimeSpan.FromSeconds(10));
        one[0].ExpiresAt.Should().Be(one[0].SentAt + JobMasterConstants.SignalsTimeToLive);
        (await reader.GetAsync(SignalType.WorkerGracefulStop)).Should().BeEmpty();
    }

    [Fact]
    public async Task SendAsync_WhileOneIsPending_ReturnsFalse_AndKeepsIt()
    {
        var sut = NewService();
        (await sut.SendAsync(SignalType.WorkerGracefulStop, "w1", Data(("A", "1")))).Should().BeTrue();

        (await sut.SendAsync(SignalType.WorkerGracefulStop, "w1", Data(("C", "3")))).Should().BeFalse();

        var signals = await NewService().GetAsync(SignalType.WorkerGracefulStop);
        signals.Should().ContainSingle();
        signals[0].Data.Should().Equal(new Dictionary<string, string> { ["A"] = "1" });
    }

    [Fact]
    public async Task SendAsync_OverAnExpiredOneNotDeletedYet_ReplacesItWhole()
    {
        StoreSignal(Signal(SignalType.WorkerGracefulStop, "w1", ("A", "1"), ("B", "2")), DateTime.UtcNow.AddSeconds(-1));

        (await NewService().SendAsync(SignalType.WorkerGracefulStop, "w1", Data(("C", "3")))).Should().BeTrue();

        var signals = await NewService().GetAsync(SignalType.WorkerGracefulStop);
        signals.Should().ContainSingle();
        signals[0].Data.Should().Equal(new Dictionary<string, string> { ["C"] = "3" });
        signals[0].ExpiresAt.Should().BeAfter(DateTime.UtcNow);
    }

    [Fact]
    public async Task Send_SavesIt_ThenWhileItIsPending_ReturnsFalse_AndKeepsIt()
    {
        var sut = NewService();
        sut.Send(SignalType.JobAbort, "job1", Data(("A", "1"))).Should().BeTrue();

        sut.Send(SignalType.JobAbort, "job1", Data(("C", "3"))).Should().BeFalse();

        var signals = await NewService().GetAsync(SignalType.JobAbort);
        signals.Should().ContainSingle();
        signals[0].Data.Should().Equal(new Dictionary<string, string> { ["A"] = "1" });
    }

    [Fact]
    public async Task Send_OverAnExpiredOneNotDeletedYet_ReplacesItWhole()
    {
        StoreSignal(Signal(SignalType.JobAbort, "job1", ("A", "1"), ("B", "2")), DateTime.UtcNow.AddSeconds(-1));

        NewService().Send(SignalType.JobAbort, "job1", Data(("C", "3"))).Should().BeTrue();

        var signals = await NewService().GetAsync(SignalType.JobAbort);
        signals.Should().ContainSingle();
        signals[0].Data.Should().Equal(new Dictionary<string, string> { ["C"] = "3" });
        signals[0].ExpiresAt.Should().BeAfter(DateTime.UtcNow);
    }

    [Fact]
    public async Task SendAsync_WhenTheInsertFailsForAnotherReason_Throws()
    {
        repo.Setup(x => x.InsertAsync(It.IsAny<GenericRecordEntry>())).ThrowsAsync(new InvalidOperationException("down"));

        await FluentActions.Awaiting(() => NewService().SendAsync(SignalType.JobAbort, "job1"))
            .Should().ThrowAsync<InvalidOperationException>().WithMessage("down");
    }

    [Fact]
    public async Task AckAsync_ThenANewReader_DoesNotGetIt_AndMissingOnesAreFine()
    {
        var sut = NewService();
        await sut.SendAsync(SignalType.WorkerImmediateStop, "w1");
        await sut.SendAsync(SignalType.WorkerImmediateStop, "w2");
        (await sut.GetAsync(SignalType.WorkerImmediateStop)).Should().HaveCount(2);

        await sut.AckAsync(SignalType.WorkerImmediateStop, new List<string> { "w1", "missing" });

        var signals = await NewService().GetAsync(SignalType.WorkerImmediateStop);
        signals.Select(x => x.ResourceId).Should().BeEquivalentTo("w2");
    }

    [Fact]
    public async Task GetAsync_HidesASignalThatExpiredWhileInMemory()
    {
        StoreSignal(Signal(SignalType.JobAbort, "job1"), DateTime.UtcNow.AddMilliseconds(500));
        var sut = NewService();
        (await sut.GetAsync(SignalType.JobAbort)).Should().ContainSingle();

        await Task.Delay(600);

        (await sut.GetAsync(SignalType.JobAbort)).Should().BeEmpty();
    }

    [Fact]
    public async Task SendAsync_WithoutAResource_Throws_AndChangesNothing()
    {
        var sut = NewService();

        await FluentActions.Awaiting(() => sut.SendAsync(SignalType.JobAbort, " ")).Should().ThrowAsync<ArgumentException>();

        store.Should().BeEmpty(); // neither the signal nor a sentinel
    }

    [Fact]
    public async Task SendAndAck_NotifyBeforeTheWrite()
    {
        var calls = new List<string>();
        var mockSentinel = NewSentinelMock(calls);
        repo.Setup(x => x.InsertAsync(It.IsAny<GenericRecordEntry>())).Callback(() => calls.Add("insert")).Returns(Task.CompletedTask);
        repo.Setup(x => x.DeleteAsync(It.IsAny<string>(), It.IsAny<string>())).Callback(() => calls.Add("delete")).Returns(Task.CompletedTask);
        var sut = NewService(mockSentinel.Object);

        await sut.SendAsync(SignalType.JobAbort, "job1");
        await sut.AckAsync(SignalType.JobAbort, new List<string> { "job1" });
        await sut.AckAsync(SignalType.JobAbort, new List<string>());

        calls.Should().Equal("notify", "insert", "notify", "delete");
    }

    [Fact]
    public async Task SendAsync_WhenTheNotifyFails_SavesNothing()
    {
        var mockSentinel = NewSentinelMock(new List<string>());
        mockSentinel.Setup(x => x.NotifyChanges(It.IsAny<string>())).Throws(new InvalidOperationException("down"));
        var sut = NewService(mockSentinel.Object);

        await FluentActions.Awaiting(() => sut.SendAsync(SignalType.JobAbort, "job1")).Should().ThrowAsync<InvalidOperationException>();

        repo.Verify(x => x.InsertAsync(It.IsAny<GenericRecordEntry>()), Times.Never);
    }

    [Fact]
    public async Task DeleteAsync_LogsOnlyWhenASignalWasThere()
    {
        var logger = new Mock<IJobMasterLogger>(MockBehavior.Loose);
        var sut = NewService(logger: logger.Object);
        await sut.SendAsync(SignalType.JobAbort, "job1");

        await sut.DeleteAsync(SignalType.JobAbort, "job1", "the job is final");
        await sut.DeleteAsync(SignalType.JobAbort, "job1", "the job is final");

        store.Keys.Should().NotContain(Key(MasterGenericRecordGroupIds.JobAbortSignal, "job1"));
        logger.Verify(x => x.Log(
                JobMasterLogLevel.Warning,
                It.Is<string>(m => m.Contains("the job is final")),
                JobMasterLogCategory.Job,
                "job1",
                It.IsAny<Exception?>(),
                It.IsAny<string?>(),
                It.IsAny<string?>(),
                It.IsAny<int?>()),
            Times.Once);
    }

    [Fact]
    public async Task Delete_LogsOnlyWhenASignalWasThere()
    {
        var logger = new Mock<IJobMasterLogger>(MockBehavior.Loose);
        var sut = NewService(logger: logger.Object);
        await sut.SendAsync(SignalType.JobAbort, "job1");

        sut.Delete(SignalType.JobAbort, "job1", "the job was rescheduled");
        sut.Delete(SignalType.JobAbort, "job1", "the job was rescheduled");

        store.Keys.Should().NotContain(Key(MasterGenericRecordGroupIds.JobAbortSignal, "job1"));
        logger.Verify(x => x.Log(
                JobMasterLogLevel.Warning,
                It.Is<string>(m => m.Contains("the job was rescheduled")),
                JobMasterLogCategory.Job,
                "job1",
                It.IsAny<Exception?>(),
                It.IsAny<string?>(),
                It.IsAny<string?>(),
                It.IsAny<int?>()),
            Times.Once);
    }

    private MasterSignalService NewService(
        IMasterChangesSentinelService? sentinelService = null,
        IJobMasterLogger? logger = null)
    {
        var s = sentinelService ?? sentinel;
        var factory = new SentinelRefreshedSnapshotFactory(cache, s, Mock.Of<IJobMasterLogger>());
        factories.Add(factory);
        return new MasterSignalService(
            clusterConfig, repo.Object, s, DuplicateClassifier(), factory, logger ?? Mock.Of<IJobMasterLogger>());
    }

    // Like the cluster classifier: recognizes the Sdk duplicate exception, nothing else.
    private static IClusterStorageExceptionClassifier DuplicateClassifier()
    {
        var m = new Mock<IClusterStorageExceptionClassifier>();
        m.Setup(x => x.Classify(It.IsAny<Exception>()))
            .Returns((Exception ex) => ex is StorageDuplicateException ? StorageErrorKind.DuplicateKey : null);
        return m.Object;
    }

    private Mock<IMasterChangesSentinelService> NewSentinelMock(List<string> calls)
    {
        var m = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        m.SetupGet(x => x.ClusterConnConfig).Returns(clusterConfig);
        m.Setup(x => x.NotifyChanges(It.IsAny<string>())).Callback(() => calls.Add("notify"));
        return m;
    }

    private static IDictionary<string, string> Data(params (string Key, string Value)[] data)
        => data.ToDictionary(x => x.Key, x => x.Value);

    private static SignalRecord Signal(SignalType type, string resourceId, params (string Key, string Value)[] data) => new()
    {
        Type = type,
        ResourceId = resourceId,
        Data = data.ToDictionary(x => x.Key, x => x.Value),
    };

    // Written straight to the store, with an expiry SendAsync wouldn't set.
    private void StoreSignal(SignalRecord signal, DateTime expiresAt)
    {
        signal.ClusterId = clusterId;
        signal.SentAt = DateTime.UtcNow;
        signal.ExpiresAt = expiresAt;
        var groupId = signal.Type switch
        {
            SignalType.JobAbort => MasterGenericRecordGroupIds.JobAbortSignal,
            SignalType.WorkerGracefulStop => MasterGenericRecordGroupIds.WorkerGracefulStopSignal,
            _ => MasterGenericRecordGroupIds.WorkerImmediateStopSignal,
        };
        var entry = GenericRecordEntries.Create(clusterId, groupId, signal.ResourceId, signal, expiresAt: expiresAt);
        store[Key(entry.GroupId, entry.EntryId)] = entry;
    }

    private static string Key(string groupId, string id) => $"{groupId}:{id}";
}
