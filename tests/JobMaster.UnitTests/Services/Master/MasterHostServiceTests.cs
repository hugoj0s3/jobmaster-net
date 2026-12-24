using JobMaster.Sdk;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Cache;
using JobMaster.Engine.Services.Master;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.UnitTests.Services.Master;

/// <summary>
/// A host deleted with <see cref="MasterHostService.DeleteHostsAsync"/> must not show up in a later
/// <see cref="MasterHostService.QueryAllAsync"/>: the delete notifies the change sentinel, so a reader whose copy was
/// loaded before it reloads. Uses the real <see cref="JobMasterInMemoryCache"/> and <see cref="MasterChangesSentinelService"/>.
/// </summary>
public class MasterHostServiceTests
{
    [Fact]
    public async Task DeleteHostsAsync_ThenAnotherReaderQueries_ShouldNotReturnDeletedHost()
    {
        var clusterId = $"c{JobMasterRandomUtil.NewGuid4():N}";
        var clusterConfig = JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);

        var store = new Dictionary<string, GenericRecordEntry>();
        var repo = new Mock<IMasterGenericRecordRepository>(MockBehavior.Loose);

        repo.Setup(x => x.InsertAsync(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => store[$"{e.GroupId}:{e.EntryId}"] = e)
            .Returns(Task.CompletedTask);
        repo.Setup(x => x.Upsert(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => store[$"{e.GroupId}:{e.EntryId}"] = e);
        repo.Setup(x => x.UpsertAsync(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => store[$"{e.GroupId}:{e.EntryId}"] = e)
            .Returns(Task.CompletedTask);
        repo.Setup(x => x.DeleteAsync(It.IsAny<string>(), It.IsAny<string>()))
            .Callback<string, string>((groupId, id) => store.Remove($"{groupId}:{id}"))
            .Returns(Task.CompletedTask);
        repo.Setup(x => x.QueryAsync(It.IsAny<string>(), null))
            .ReturnsAsync((string groupId, GenericRecordQueryCriteria? _) =>
                store.Values.Where(v => v.GroupId == groupId).ToList());
        repo.Setup(x => x.Get(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<bool>()))
            .Returns((string groupId, string id, bool _) =>
                store.TryGetValue($"{groupId}:{id}", out var e) ? e : null);

        // Real cache + real sentinel service (not mocked) so the actual invalidation path runs.
        var cache = new JobMasterInMemoryCache();
        var sentinel = new MasterChangesSentinelService(clusterConfig, cache, repo.Object);

        var heartbeat = new Mock<IMasterHeartbeatService>(MockBehavior.Loose);
        heartbeat.Setup(x => x.GetLastHeartbeats(ResourceHeartbeatType.Host, It.IsAny<IList<string>>()))
            .Returns(new Dictionary<string, DateTime?>());

        var exceptionClassifier = new Mock<IClusterStorageExceptionClassifier>(MockBehavior.Loose);
        var statsProvider = new Mock<IHostStatsProvider>(MockBehavior.Loose);
        statsProvider.Setup(x => x.GetStatsAsync()).ReturnsAsync(new HostStatsInfo());

        MasterHostService NewService() => new(
            clusterConfig, repo.Object, heartbeat.Object, sentinel, exceptionClassifier.Object, statsProvider.Object,
            new SentinelRefreshedSnapshotFactory(cache, sentinel, Mock.Of<IJobMasterLogger>()));

        var sut = NewService();

        var host = await sut.RegisterNewHostAsync();

        var afterRegister = await sut.QueryAllAsync();
        afterRegister.Should().ContainSingle(h => h.Id == host.Id);

        await sut.DeleteHostsAsync(new List<string> { host.Id });

        // Another reader (another process, or this one at its next check) finds the cached list older than the sentinel.
        var afterDelete = await NewService().QueryAllAsync();
        afterDelete.Should().NotContain(h => h.Id == host.Id);
    }
}
