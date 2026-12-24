using JobMaster.Sdk;
using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Sdk.Services;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.BucketSelector;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using Moq;
using JobMaster.Engine.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Cache;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.UnitTests.Services.Master;

public class MasterBucketsServiceTests
{
    [Fact]
    public void Create_WhenWorkerNotFound_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        clusterConfig.AddAgentConnectionString("agent", "conn", "repo");

        var repo = NewRepoMock(clusterConfig);
        var sentinel = NewSentinelMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        workers.Setup(x => x.GetWorkerAsync("w")).ReturnsAsync((AgentWorkerRecord?)null);

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            repo.Object,
            sentinel.Object,
            workers.Object,
            dispatcher.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            new SentinelRefreshedSnapshotFactory(cache.Object, sentinel.Object, logger.Object),
            logger.Object);

        var act = async () => await sut.CreateAsync(new AgentConnectionIdRecord(clusterId, "agent").IdValue, "w", JobRecordPriority.High);
        act.Should().ThrowAsync<ArgumentException>().WithParameterName("workerId");
    }

    [Fact]
    public void Create_WhenGeneratedBucketIdIsInvalid_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        clusterConfig.AddAgentConnectionString("agent", "conn", "repo");

        var repo = NewRepoMock(clusterConfig);
        var sentinel = NewSentinelMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        var worker = new AgentWorkerRecord
        {
            ClusterId = clusterId,
            Id = "w",
            Name = "invalid name",
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "agent").IdValue,
            WorkerLane = "lane"
        };

        workers.Setup(x => x.GetWorkerAsync("w")).ReturnsAsync(worker);

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            repo.Object,
            sentinel.Object,
            workers.Object,
            dispatcher.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            new SentinelRefreshedSnapshotFactory(cache.Object, sentinel.Object, logger.Object),
            logger.Object);

        var act =  async () => await sut.CreateAsync(new AgentConnectionIdRecord(clusterId, "agent").IdValue, "w", JobRecordPriority.High);
        act.Should().ThrowAsync<ArgumentException>().WithParameterName("Id");

        repo.Verify(x => x.Insert(It.IsAny<GenericRecordEntry>()), Times.Never);
        dispatcher.Verify(x => x.CreateBucketAsync(It.IsAny<AgentConnectionIdRecord>(), It.IsAny<string>()), Times.Never);
        sentinel.Verify(x => x.NotifyChanges(It.IsAny<string>()), Times.Never);
    }

    [Fact]
    public async Task Create_ShouldInsertBucket_NotifySentinel_AndDispatchCreateBucket()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        clusterConfig.AddAgentConnectionString("agent", "conn", "repo");

        var repo = NewRepoMock(clusterConfig);
        var sentinel = NewSentinelMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        var worker = new AgentWorkerRecord
        {
            ClusterId = clusterId,
            Id = "w",
            Name = "worker",
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "agent").IdValue,
            HostId = new HostIdRecord(clusterId, "host").IdValue,
            HostDisplayName = "host",
            WorkerLane = "lane"
        };

        workers.Setup(x => x.GetWorkerAsync("w")).ReturnsAsync(worker);
        workers.Setup(x => x.GetWorker("w")).Returns(worker);

        GenericRecordEntry? inserted = null;
        repo.Setup(x => x.InsertAsync(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(gr => inserted = gr)
            .Returns(Task.CompletedTask);

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            repo.Object,
            sentinel.Object,
            workers.Object,
            dispatcher.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            new SentinelRefreshedSnapshotFactory(cache.Object, sentinel.Object, logger.Object),
            logger.Object);

        var created = await sut.CreateAsync(new AgentConnectionIdRecord(clusterId, "agent").IdValue, "w", JobRecordPriority.High);

        created.ClusterId.Should().Be(clusterId);
        created.AgentWorkerId.Should().Be("w");
        created.Priority.Should().Be(JobRecordPriority.High);
        created.Status.Should().Be(BucketRecordStatus.Active);
        created.RepoType.Should().Be("repo");
        created.WorkerLane.Should().Be("lane");

        inserted.Should().NotBeNull();
        inserted!.GroupId.Should().Be(MasterGenericRecordGroupIds.Bucket);
        inserted.EntryId.Should().Be(created.Id);

        dispatcher.Verify(x => x.CreateBucketAsync(It.Is<AgentConnectionIdRecord>(a => a.IdValue == $"{clusterId}:agent"), created.Id), Times.Once);

        var keys = JobMasterSentinelKeys.For(clusterId);
        sentinel.Verify(x => x.NotifyChanges(keys.AllBuckets()), Times.Once);
        sentinel.Verify(x => x.NotifyChanges(keys.Bucket(created.Id)), Times.Once);
    }

    [Fact]
    public async Task Destroy_WhenBucketDoesNotExist_ShouldDoNothing()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var repo = NewRepoMock(clusterConfig);
        var sentinel = NewSentinelMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        repo.Setup(x => x.Get(MasterGenericRecordGroupIds.Bucket, "missing", false)).Returns((GenericRecordEntry?)null);

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            repo.Object,
            sentinel.Object,
            workers.Object,
            dispatcher.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            new SentinelRefreshedSnapshotFactory(cache.Object, sentinel.Object, logger.Object),
            logger.Object);

        await sut.DestroyAsync("missing");

        repo.Verify(x => x.Delete(It.IsAny<string>(), It.IsAny<string>()), Times.Never);
        dispatcher.Verify(x => x.DestroyBucketAsync(It.IsAny<AgentConnectionIdRecord>(), It.IsAny<string>()), Times.Never);
        sentinel.Verify(x => x.NotifyChanges(It.IsAny<string>()), Times.Never);
    }

    [Fact]
    public async Task Destroy_ReadyToDeleteBucket_ShouldDelete_DestroyOnAgent_AndNotifySentinels()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var repo = NewRepoMock(clusterConfig);
        var sentinel = NewSentinelMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        var agent = new AgentConnectionIdRecord(clusterId, "agent");
        var bucket = new BucketModel(clusterId)
        {
            Id = "b1",
            Name = "b1",
            AgentConnectionId = agent,
            AgentWorkerId = "w",
            Priority = JobPriority.High,
            Status = BucketStatus.ReadyToDelete,
            CreatedAt = DateTime.UtcNow,
            RepositoryTypeId = "repo",
            WorkerLane = "lane"
        };

        var entry = GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.Bucket, bucket.Id, bucket);
        repo.Setup(x => x.GetAsync(MasterGenericRecordGroupIds.Bucket, bucket.Id, false)).ReturnsAsync(entry);

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            repo.Object,
            sentinel.Object,
            workers.Object,
            dispatcher.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            new SentinelRefreshedSnapshotFactory(cache.Object, sentinel.Object, logger.Object),
            logger.Object);

        await sut.DestroyAsync(bucket.Id);

        repo.Verify(x => x.DeleteAsync(MasterGenericRecordGroupIds.Bucket, bucket.Id), Times.Once);
        dispatcher.Verify(x => x.DestroyBucketAsync(It.Is<AgentConnectionIdRecord>(a => a.IdValue == agent.IdValue), bucket.Id), Times.Once);

        var keys = JobMasterSentinelKeys.For(clusterId);
        sentinel.Verify(x => x.NotifyChanges(keys.Bucket(bucket.Id)), Times.Once);
    }

    [Fact]
    public async Task Destroy_ReadyToDeleteStandardBucket_WhenHasJobs_ShouldNotDelete()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var repo = NewRepoMock(clusterConfig);
        var sentinel = NewSentinelMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        var agent = new AgentConnectionIdRecord(clusterId, "agent");
        var bucket = new BucketModel(clusterId)
        {
            Id = "b1",
            Name = "b1",
            AgentConnectionId = agent,
            AgentWorkerId = "w",
            Priority = JobPriority.High,
            Status = BucketStatus.ReadyToDelete,
            BucketType = BucketType.Standard,
            CreatedAt = DateTime.UtcNow,
            RepositoryTypeId = "repo",
            WorkerLane = "lane"
        };

        var entry = GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.Bucket, bucket.Id, bucket);
        repo.Setup(x => x.GetAsync(MasterGenericRecordGroupIds.Bucket, bucket.Id, false)).ReturnsAsync(entry);
        dispatcher.Setup(x => x.HasJobsAsync(It.IsAny<AgentConnectionIdRecord>(), bucket.Id)).ReturnsAsync(true);

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            repo.Object,
            sentinel.Object,
            workers.Object,
            dispatcher.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            new SentinelRefreshedSnapshotFactory(cache.Object, sentinel.Object, logger.Object),
            logger.Object);

        await sut.DestroyAsync(bucket.Id);

        repo.Verify(x => x.DeleteAsync(MasterGenericRecordGroupIds.Bucket, bucket.Id), Times.Never);
        dispatcher.Verify(x => x.DestroyBucketAsync(It.IsAny<AgentConnectionIdRecord>(), It.IsAny<string>()), Times.Never);
    }

    [Fact]
    public async Task Destroy_ReadyToDeleteFallbackBucket_WhenHasJobs_ShouldStillDelete()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var repo = NewRepoMock(clusterConfig);
        var sentinel = NewSentinelMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        var fallbackAgent = new AgentConnectionIdRecord(clusterId, JobMasterConstants.MasterFallbackAgentConnName);
        var bucket = new BucketModel(clusterId)
        {
            Id = "fallback-b1",
            Name = "fallback-b1",
            AgentConnectionId = fallbackAgent,
            AgentWorkerId = "w",
            Priority = JobPriority.Critical,
            Status = BucketStatus.ReadyToDelete,
            BucketType = BucketType.Fallback,
            CreatedAt = DateTime.UtcNow,
            RepositoryTypeId = "repo",
        };

        var entry = GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.Bucket, bucket.Id, bucket);
        repo.Setup(x => x.GetAsync(MasterGenericRecordGroupIds.Bucket, bucket.Id, false)).ReturnsAsync(entry);
        // Even though jobs are still present, a fallback bucket must be destroyed anyway.
        dispatcher.Setup(x => x.HasJobsAsync(It.IsAny<AgentConnectionIdRecord>(), bucket.Id)).ReturnsAsync(true);

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            repo.Object,
            sentinel.Object,
            workers.Object,
            dispatcher.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            new SentinelRefreshedSnapshotFactory(cache.Object, sentinel.Object, logger.Object),
            logger.Object);

        await sut.DestroyAsync(bucket.Id);

        repo.Verify(x => x.DeleteAsync(MasterGenericRecordGroupIds.Bucket, bucket.Id), Times.Once);
        dispatcher.Verify(x => x.DestroyBucketAsync(It.Is<AgentConnectionIdRecord>(a => a.IdValue == fallbackAgent.IdValue), bucket.Id), Times.Once);
        dispatcher.Verify(x => x.HasJobsAsync(It.IsAny<AgentConnectionIdRecord>(), It.IsAny<string>()), Times.Never);
    }

    [Fact]
    public void SelectBucket_LoadsAllBuckets_FiltersAndSelects()
    {
        var (sut, repo, selector) = NewSutWithBuckets(out _);

        var selected = sut.SelectBucket(JobMasterConstants.BucketDefaultAllowDiscrepancy, JobRecordPriority.High, "lane");

        selected.Should().NotBeNull();
        selected!.Id.Should().Be("b1");
        selector.Verify(x => x.Select(It.Is<IList<BucketRecord>>(lst => lst.Count == 1 && lst[0].Id == "b1")), Times.Once);

        // The second read comes from the snapshot.
        sut.SelectBucket(JobMasterConstants.BucketDefaultAllowDiscrepancy, JobRecordPriority.High, "lane");
        repo.Verify(x => x.QueryAsync(MasterGenericRecordGroupIds.Bucket, It.IsAny<GenericRecordQueryCriteria?>()), Times.Once);
    }

    [Fact]
    public async Task SelectBucketAsync_LoadsAllBuckets_FiltersAndSelects()
    {
        var (sut, repo, selector) = NewSutWithBuckets(out _);

        var selected = await sut.SelectBucketAsync(JobMasterConstants.BucketDefaultAllowDiscrepancy, JobRecordPriority.High, "lane");

        selected.Should().NotBeNull();
        selected!.Id.Should().Be("b1");
        selector.Verify(x => x.Select(It.Is<IList<BucketRecord>>(lst => lst.Count == 1 && lst[0].Id == "b1")), Times.Once);

        await sut.SelectBucketAsync(JobMasterConstants.BucketDefaultAllowDiscrepancy, JobRecordPriority.High, "lane");
        repo.Verify(x => x.QueryAsync(MasterGenericRecordGroupIds.Bucket, It.IsAny<GenericRecordQueryCriteria?>()), Times.Once);
    }

    // Callers change what they get and then save it: they must never change the snapshot's shared records.
    [Fact]
    public void Get_ReturnsACopy()
    {
        var (sut, repo, _) = NewSutWithBuckets(out _);

        var first = sut.Get("b1", JobMasterConstants.BucketFastAllowDiscrepancy);
        first!.Status = BucketRecordStatus.Lost;

        var second = sut.Get("b1", JobMasterConstants.BucketFastAllowDiscrepancy);
        second!.Status.Should().Be(BucketRecordStatus.Active);
        sut.Get("missing", JobMasterConstants.BucketFastAllowDiscrepancy).Should().BeNull();
        repo.Verify(x => x.QueryAsync(MasterGenericRecordGroupIds.Bucket, It.IsAny<GenericRecordQueryCriteria?>()), Times.Once);
    }

    // The process that changes a bucket sees the change right away, not at the next check.
    [Fact]
    public async Task UpdateAsync_ThenGet_SeesTheChange()
    {
        var (sut, _, _) = NewSutWithBuckets(out var stored);

        var bucket = sut.Get("b1", JobMasterConstants.BucketFastAllowDiscrepancy)!;
        bucket.Status = BucketRecordStatus.Draining;
        await sut.UpdateAsync(bucket);

        sut.Get("b1", JobMasterConstants.BucketFastAllowDiscrepancy)!.Status.Should().Be(BucketRecordStatus.Draining);
        stored["b1"].ToObject<BucketModel>()!.Status.Should().Be(BucketStatus.Draining);
    }

    // b1 matches (High, "lane", assigned, known agent); b2 has no worker; b3 has an unknown agent connection.
    // The repository mock keeps the entries in `stored`, so writes are seen by the next load.
    private static (MasterBucketsService Sut, Mock<IMasterGenericRecordRepository> Repo, Mock<IBucketSelectorAlgorithm> Selector)
        NewSutWithBuckets(out Dictionary<string, GenericRecordEntry> stored)
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        clusterConfig.AddAgentConnectionString("agent", "conn", "repo");

        BucketModel NewBucket(string id, string agent, string? workerId) => new(clusterId)
        {
            Id = id,
            Name = id,
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, agent),
            AgentWorkerId = workerId,
            Priority = JobPriority.High,
            Status = BucketStatus.Active,
            CreatedAt = DateTime.UtcNow,
            WorkerLane = "lane"
        };

        var entries = new[] { NewBucket("b1", "agent", "w"), NewBucket("b2", "agent", null), NewBucket("b3", "missing", "w") }
            .ToDictionary(b => b.Id, b => GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.Bucket, b.Id, b));
        stored = entries;

        var repo = NewRepoMock(clusterConfig);
        repo.Setup(x => x.QueryAsync(MasterGenericRecordGroupIds.Bucket, It.IsAny<GenericRecordQueryCriteria?>()))
            .ReturnsAsync(() => entries.Values.ToList());
        repo.Setup(x => x.GetAsync(MasterGenericRecordGroupIds.Bucket, It.IsAny<string>(), It.IsAny<bool>()))
            .ReturnsAsync((string _, string id, bool _) => entries.TryGetValue(id, out var e) ? e : null);
        repo.Setup(x => x.UpsertAsync(It.IsAny<GenericRecordEntry>()))
            .Callback<GenericRecordEntry>(e => entries[e.EntryId] = e)
            .Returns(Task.CompletedTask);

        var selector = NewSelectorMock();
        selector.Setup(x => x.Select(It.IsAny<IList<BucketRecord>>()))
            .Returns<IList<BucketRecord>>(lst => lst.FirstOrDefault());

        var sentinel = NewSentinelMock(clusterConfig).Object;
        var logger = new Mock<IJobMasterLogger>().Object;
        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            repo.Object,
            sentinel,
            NewWorkersMock(clusterConfig).Object,
            NewDispatcherMock(clusterConfig).Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel, logger),
            logger);

        return (sut, repo, selector);
    }

    private static string NewClusterId() => $"c{JobMasterRandomUtil.NewGuid4():N}";

    private static JobMasterClusterConnectionConfig CreateClusterConfig(string clusterId)
        => JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);

    private static Mock<IMasterGenericRecordRepository> NewRepoMock(JobMasterClusterConnectionConfig cfg)
    {
        var m = new Mock<IMasterGenericRecordRepository>(MockBehavior.Loose);
        return m;
    }

    private static Mock<IMasterChangesSentinelService> NewSentinelMock(JobMasterClusterConnectionConfig cfg)
    {
        var m = new Mock<IMasterChangesSentinelService>(MockBehavior.Loose);
        m.SetupGet(x => x.ClusterConnConfig).Returns(cfg);
        return m;
    }


    private static Mock<IMasterAgentWorkersService> NewWorkersMock(JobMasterClusterConnectionConfig cfg)
    {
        var m = new Mock<IMasterAgentWorkersService>(MockBehavior.Loose);
        m.SetupGet(x => x.ClusterConnConfig).Returns(cfg);
        return m;
    }

    private static Mock<IAgentJobsDispatcherService> NewDispatcherMock(JobMasterClusterConnectionConfig cfg)
    {
        var m = new Mock<IAgentJobsDispatcherService>(MockBehavior.Loose);
        m.SetupGet(x => x.ClusterConnConfig).Returns(cfg);
        return m;
    }


    private static Mock<IJobMasterInMemoryCache> NewCacheMock()
        => new(MockBehavior.Loose);

    private static Mock<IBucketSelectorAlgorithm> NewSelectorMock()
        => new(MockBehavior.Loose);
}
