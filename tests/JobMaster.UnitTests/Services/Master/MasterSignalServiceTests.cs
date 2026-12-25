using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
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
        repo.Setup(x => x.Upsert(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => store[Key(e.GroupId, e.EntryId)] = e);
        repo.Setup(x => x.DeleteAsync(It.IsAny<string>(), It.IsAny<string>()))
            .Callback<string, string>((groupId, id) => store.Remove(Key(groupId, id)))
            .Returns(Task.CompletedTask);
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
        await sut.SendAsync(Signal(SignalType.JobAbort, "job1", ("ScheduledAt", "2026-12-25T10:00:00Z")));
        await sut.SendAsync(Signal(SignalType.JobAbort, "job2"));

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
        (await reader.GetAsync(SignalType.WorkerGracefulStop)).Should().BeEmpty();
    }

    [Fact]
    public async Task SendAsync_Again_ReplacesTheSignalWhole()
    {
        var sut = NewService();
        await sut.SendAsync(Signal(SignalType.WorkerGracefulStop, "w1", ("A", "1"), ("B", "2")));
        (await sut.GetAsync(SignalType.WorkerGracefulStop)).Should().ContainSingle();

        await sut.SendAsync(Signal(SignalType.WorkerGracefulStop, "w1", ("C", "3")));

        var signals = await NewService().GetAsync(SignalType.WorkerGracefulStop);
        signals.Should().ContainSingle();
        signals[0].Data.Should().Equal(new Dictionary<string, string> { ["C"] = "3" });
    }

    [Fact]
    public async Task AckAsync_ThenANewReader_DoesNotGetIt_AndMissingOnesAreFine()
    {
        var sut = NewService();
        await sut.SendAsync(Signal(SignalType.WorkerImmediateStop, "w1"));
        await sut.SendAsync(Signal(SignalType.WorkerImmediateStop, "w2"));
        (await sut.GetAsync(SignalType.WorkerImmediateStop)).Should().HaveCount(2);

        await sut.AckAsync(SignalType.WorkerImmediateStop, new List<string> { "w1", "missing" });

        var signals = await NewService().GetAsync(SignalType.WorkerImmediateStop);
        signals.Select(x => x.ResourceId).Should().BeEquivalentTo("w2");
    }

    [Fact]
    public async Task GetAsync_HidesASignalThatExpiredWhileInMemory()
    {
        var sut = NewService();
        var signal = Signal(SignalType.JobAbort, "job1");
        signal.ExpiresAt = DateTime.UtcNow.AddMilliseconds(500);
        await sut.SendAsync(signal);
        (await sut.GetAsync(SignalType.JobAbort)).Should().ContainSingle();

        await Task.Delay(600);

        (await sut.GetAsync(SignalType.JobAbort)).Should().BeEmpty();
    }

    [Fact]
    public async Task SendAsync_WithoutAResourceOrAlreadyExpired_Throws_AndChangesNothing()
    {
        var sut = NewService();
        var expired = Signal(SignalType.JobAbort, "job1");
        expired.ExpiresAt = DateTime.UtcNow.AddSeconds(-1);

        await FluentActions.Awaiting(() => sut.SendAsync(Signal(SignalType.JobAbort, " "))).Should().ThrowAsync<ArgumentException>();
        await FluentActions.Awaiting(() => sut.SendAsync(expired)).Should().ThrowAsync<ArgumentException>();

        store.Should().BeEmpty(); // neither the signal nor a sentinel
    }

    [Fact]
    public async Task SendAndAck_NotifyBeforeTheWrite()
    {
        var calls = new List<string>();
        var mockSentinel = NewSentinelMock(calls);
        repo.Setup(x => x.UpsertAsync(It.IsAny<GenericRecordEntry>())).Callback(() => calls.Add("upsert")).Returns(Task.CompletedTask);
        repo.Setup(x => x.DeleteAsync(It.IsAny<string>(), It.IsAny<string>())).Callback(() => calls.Add("delete")).Returns(Task.CompletedTask);
        var sut = NewService(mockSentinel.Object);

        await sut.SendAsync(Signal(SignalType.JobAbort, "job1"));
        await sut.AckAsync(SignalType.JobAbort, new List<string> { "job1" });
        await sut.AckAsync(SignalType.JobAbort, new List<string>());

        calls.Should().Equal("notify", "upsert", "notify", "delete");
    }

    [Fact]
    public async Task SendAsync_WhenTheNotifyFails_SavesNothing()
    {
        var mockSentinel = NewSentinelMock(new List<string>());
        mockSentinel.Setup(x => x.NotifyChanges(It.IsAny<string>())).Throws(new InvalidOperationException("down"));
        var sut = NewService(mockSentinel.Object);

        await FluentActions.Awaiting(() => sut.SendAsync(Signal(SignalType.JobAbort, "job1"))).Should().ThrowAsync<InvalidOperationException>();

        repo.Verify(x => x.UpsertAsync(It.IsAny<GenericRecordEntry>()), Times.Never);
    }

    private MasterSignalService NewService(IMasterChangesSentinelService? sentinelService = null)
    {
        var s = sentinelService ?? sentinel;
        var factory = new SentinelRefreshedSnapshotFactory(cache, s, Mock.Of<IJobMasterLogger>());
        factories.Add(factory);
        return new MasterSignalService(
            clusterConfig, repo.Object, s, Mock.Of<IClusterStorageExceptionClassifier>(), factory);
    }

    private Mock<IMasterChangesSentinelService> NewSentinelMock(List<string> calls)
    {
        var m = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        m.SetupGet(x => x.ClusterConnConfig).Returns(clusterConfig);
        m.Setup(x => x.NotifyChanges(It.IsAny<string>())).Callback(() => calls.Add("notify"));
        return m;
    }

    private static SignalRecord Signal(SignalType type, string resourceId, params (string Key, string Value)[] data) => new()
    {
        Type = type,
        ResourceId = resourceId,
        Data = data.ToDictionary(x => x.Key, x => x.Value),
        ExpiresAt = DateTime.UtcNow.AddMinutes(10),
    };

    private static string Key(string groupId, string id) => $"{groupId}:{id}";
}
