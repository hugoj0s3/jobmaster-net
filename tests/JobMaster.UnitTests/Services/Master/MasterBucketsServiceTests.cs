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
        var locker = NewLockerMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var masterConfig = NewMasterClusterConfigurationMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        workers.Setup(x => x.GetWorkerAsync("w")).ReturnsAsync((AgentWorkerRecord?)null);

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            cache.Object,
            repo.Object,
            sentinel.Object,
            locker.Object,
            workers.Object,
            dispatcher.Object,
            masterConfig.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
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
        var locker = NewLockerMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var masterConfig = NewMasterClusterConfigurationMock(clusterConfig);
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
            cache.Object,
            repo.Object,
            sentinel.Object,
            locker.Object,
            workers.Object,
            dispatcher.Object,
            masterConfig.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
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
        var locker = NewLockerMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var masterConfig = NewMasterClusterConfigurationMock(clusterConfig);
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
            cache.Object,
            repo.Object,
            sentinel.Object,
            locker.Object,
            workers.Object,
            dispatcher.Object,
            masterConfig.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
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

        var keys = new JobMasterSentinelKeys(clusterId);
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
        var locker = NewLockerMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var masterConfig = NewMasterClusterConfigurationMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        repo.Setup(x => x.Get(MasterGenericRecordGroupIds.Bucket, "missing", false)).Returns((GenericRecordEntry?)null);

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            cache.Object,
            repo.Object,
            sentinel.Object,
            locker.Object,
            workers.Object,
            dispatcher.Object,
            masterConfig.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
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
        var locker = NewLockerMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var masterConfig = NewMasterClusterConfigurationMock(clusterConfig);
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
            cache.Object,
            repo.Object,
            sentinel.Object,
            locker.Object,
            workers.Object,
            dispatcher.Object,
            masterConfig.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            logger.Object);

        await sut.DestroyAsync(bucket.Id);

        repo.Verify(x => x.DeleteAsync(MasterGenericRecordGroupIds.Bucket, bucket.Id), Times.Once);
        dispatcher.Verify(x => x.DestroyBucketAsync(It.Is<AgentConnectionIdRecord>(a => a.IdValue == agent.IdValue), bucket.Id), Times.Once);

        var keys = new JobMasterSentinelKeys(clusterId);
        sentinel.Verify(x => x.NotifyChanges(keys.Bucket(bucket.Id)), Times.Once);
    }

    [Fact]
    public async Task Destroy_ReadyToDeleteStandardBucket_WhenHasJobs_ShouldNotDelete()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var repo = NewRepoMock(clusterConfig);
        var sentinel = NewSentinelMock(clusterConfig);
        var locker = NewLockerMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var masterConfig = NewMasterClusterConfigurationMock(clusterConfig);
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
            cache.Object,
            repo.Object,
            sentinel.Object,
            locker.Object,
            workers.Object,
            dispatcher.Object,
            masterConfig.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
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
        var locker = NewLockerMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var masterConfig = NewMasterClusterConfigurationMock(clusterConfig);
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
            cache.Object,
            repo.Object,
            sentinel.Object,
            locker.Object,
            workers.Object,
            dispatcher.Object,
            masterConfig.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            logger.Object);

        await sut.DestroyAsync(bucket.Id);

        repo.Verify(x => x.DeleteAsync(MasterGenericRecordGroupIds.Bucket, bucket.Id), Times.Once);
        dispatcher.Verify(x => x.DestroyBucketAsync(It.Is<AgentConnectionIdRecord>(a => a.IdValue == fallbackAgent.IdValue), bucket.Id), Times.Once);
        dispatcher.Verify(x => x.HasJobsAsync(It.IsAny<AgentConnectionIdRecord>(), It.IsAny<string>()), Times.Never);
    }

    [Fact]
    public void Get_WhenCacheHasItemAndNoChangesAfter_ShouldReturnCached()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var repo = NewRepoMock(clusterConfig);
        var sentinel = new Mock<IMasterChangesSentinelService>(MockBehavior.Strict);
        sentinel.SetupGet(x => x.ClusterConnConfig).Returns(clusterConfig);
        var locker = NewLockerMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var masterConfig = NewMasterClusterConfigurationMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        var cachedBucket = new BucketRecord
        {
            ClusterId = clusterId,
            Id = "b1",
            Name = "b1",
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "agent").IdValue,
            Priority = JobRecordPriority.High,
            Status = BucketRecordStatus.Active,
            CreatedAt = DateTime.UtcNow
        };

        var cacheKey = new JobMasterInMemoryKeys(clusterId).Bucket("b1");
        var cacheItemCreatedAt = DateTime.UtcNow;
        cache.Setup(x => x.Get<BucketRecord>(cacheKey))
            .Returns(new JobMasterInMemoryCacheItem<BucketRecord>(cacheItemCreatedAt, DateTime.UtcNow.AddMinutes(5), cachedBucket));

        var sentinelKey = new JobMasterSentinelKeys(clusterId).Bucket("b1");
        sentinel.Setup(x => x.HasChangesAfter(sentinelKey, cacheItemCreatedAt, JobMasterConstants.BucketDefaultAllowDiscrepancy))
            .Returns(false);

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            cache.Object,
            repo.Object,
            sentinel.Object,
            locker.Object,
            workers.Object,
            dispatcher.Object,
            masterConfig.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            logger.Object);

        var got = sut.Get("b1", JobMasterConstants.BucketDefaultAllowDiscrepancy);

        got.Should().NotBeNull();
        got!.Id.Should().Be("b1");
        repo.Verify(x => x.Get(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<bool>()), Times.Never);
        sentinel.Verify(x => x.HasChangesAfter(sentinelKey, cacheItemCreatedAt, JobMasterConstants.BucketDefaultAllowDiscrepancy), Times.Once);
        sentinel.VerifyNoOtherCalls();
    }

    [Fact]
    public void SelectBucket_WhenCacheMiss_ShouldQueryAssignedBuckets_Filter_AndCache()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        clusterConfig.AddAgentConnectionString("agent", "conn", "repo");

        var repo = NewRepoMock(clusterConfig);
        var sentinel = NewSentinelMock(clusterConfig);
        var locker = NewLockerMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var masterConfig = NewMasterClusterConfigurationMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        // Force cache miss
        cache.Setup(x => x.Get<List<BucketRecord>>(It.IsAny<string>())).Returns((JobMasterInMemoryCacheItem<List<BucketRecord>>?)null);
        cache.Setup(x => x.GetOrSet(
                It.IsAny<string>(),
                It.IsAny<Func<List<BucketRecord>>>(),
                It.IsAny<TimeSpan?>(),
                It.IsAny<TimeSpan?>()))
            .Returns<string, Func<List<BucketRecord>>, TimeSpan?, TimeSpan?>((key, factory, _, __) =>
            {
                var value = factory();
                cache.Object.Set(key, value, null);
                return new JobMasterInMemoryCacheItem<List<BucketRecord>>(DateTime.UtcNow, DateTime.UtcNow.AddHours(8), value);
            });

        var b1 = new BucketModel(clusterId)
        {
            Id = "b1",
            Name = "b1",
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "agent"),
            AgentWorkerId = "w",
            Priority = JobPriority.High,
            Status = BucketStatus.Active,
            CreatedAt = DateTime.UtcNow,
            WorkerLane = "lane"
        };

        var b2 = new BucketModel(clusterId)
        {
            Id = "b2",
            Name = "b2",
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "agent"),
            AgentWorkerId = null,
            Priority = JobPriority.High,
            Status = BucketStatus.Active,
            CreatedAt = DateTime.UtcNow,
            WorkerLane = "lane"
        };

        var b3 = new BucketModel(clusterId)
        {
            Id = "b3",
            Name = "b3",
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "missing"),
            AgentWorkerId = "w",
            Priority = JobPriority.High,
            Status = BucketStatus.Active,
            CreatedAt = DateTime.UtcNow,
            WorkerLane = "lane"
        };

        repo.Setup(x => x.Query(MasterGenericRecordGroupIds.Bucket, It.IsAny<GenericRecordQueryCriteria>()))
            .Returns(new List<GenericRecordEntry>
            {
                GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.Bucket, b1.Id, b1),
                GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.Bucket, b2.Id, b2),
                GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.Bucket, b3.Id, b3)
            });

        selector.Setup(x => x.Select(It.IsAny<IList<BucketRecord>>()))
            .Returns<IList<BucketRecord>>(lst => lst.FirstOrDefault());

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            cache.Object,
            repo.Object,
            sentinel.Object,
            locker.Object,
            workers.Object,
            dispatcher.Object,
            masterConfig.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            logger.Object);

        var selected = sut.SelectBucket(JobMasterConstants.BucketDefaultAllowDiscrepancy, JobRecordPriority.High, "lane");

        selected.Should().NotBeNull();
        selected!.Id.Should().Be("b1");

        cache.Verify(x => x.Set(
            new JobMasterInMemoryKeys(clusterId).AllBuckets(),
            It.Is<List<BucketRecord>>(lst => lst.Select(x => x.Id).OrderBy(x => x).SequenceEqual(new[] { "b1", "b2", "b3" })),
            null), Times.Once);

        selector.Verify(x => x.Select(It.Is<IList<BucketRecord>>(lst => lst.Count == 1 && lst[0].Id == "b1")), Times.Once);
    }

    [Fact]
    public async Task SelectBucketAsync_WhenCacheMiss_ShouldQueryAssignedBuckets_Filter_AndCache()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        clusterConfig.AddAgentConnectionString("agent", "conn", "repo");

        var repo = NewRepoMock(clusterConfig);
        var sentinel = NewSentinelMock(clusterConfig);
        var locker = NewLockerMock(clusterConfig);
        var workers = NewWorkersMock(clusterConfig);
        var dispatcher = NewDispatcherMock(clusterConfig);
        var masterConfig = NewMasterClusterConfigurationMock(clusterConfig);
        var cache = NewCacheMock();
        var selector = NewSelectorMock();
        var logger = new Mock<IJobMasterLogger>();

        // Force cache miss
        cache.Setup(x => x.Get<List<BucketRecord>>(It.IsAny<string>())).Returns((JobMasterInMemoryCacheItem<List<BucketRecord>>?)null);
        cache.Setup(x => x.GetOrSet(
                It.IsAny<string>(),
                It.IsAny<Func<List<BucketRecord>>>(),
                It.IsAny<TimeSpan?>(),
                It.IsAny<TimeSpan?>()))
            .Returns<string, Func<List<BucketRecord>>, TimeSpan?, TimeSpan?>((key, factory, _, __) =>
            {
                var value = factory();
                cache.Object.Set(key, value, null);
                return new JobMasterInMemoryCacheItem<List<BucketRecord>>(DateTime.UtcNow, DateTime.UtcNow.AddHours(8), value);
            });

        var b1 = new BucketModel(clusterId)
        {
            Id = "b1",
            Name = "b1",
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "agent"),
            AgentWorkerId = "w",
            Priority = JobPriority.High,
            Status = BucketStatus.Active,
            CreatedAt = DateTime.UtcNow,
            WorkerLane = "lane"
        };

        var b2 = new BucketModel(clusterId)
        {
            Id = "b2",
            Name = "b2",
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "agent"),
            AgentWorkerId = null,
            Priority = JobPriority.High,
            Status = BucketStatus.Active,
            CreatedAt = DateTime.UtcNow,
            WorkerLane = "lane"
        };

        var b3 = new BucketModel(clusterId)
        {
            Id = "b3",
            Name = "b3",
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "missing"),
            AgentWorkerId = "w",
            Priority = JobPriority.High,
            Status = BucketStatus.Active,
            CreatedAt = DateTime.UtcNow,
            WorkerLane = "lane"
        };

        repo.Setup(x => x.Query(MasterGenericRecordGroupIds.Bucket, It.IsAny<GenericRecordQueryCriteria>()))
            .Returns(new List<GenericRecordEntry>
            {
                GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.Bucket, b1.Id, b1),
                GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.Bucket, b2.Id, b2),
                GenericRecordEntries.Create(clusterId, MasterGenericRecordGroupIds.Bucket, b3.Id, b3)
            });

        selector.Setup(x => x.Select(It.IsAny<IList<BucketRecord>>()))
            .Returns<IList<BucketRecord>>(lst => lst.FirstOrDefault());

        var sut = new MasterBucketsService(
            clusterConfig,
            selector.Object,
            cache.Object,
            repo.Object,
            sentinel.Object,
            locker.Object,
            workers.Object,
            dispatcher.Object,
            masterConfig.Object,
            new Mock<IClusterStorageExceptionClassifier>().Object,
            logger.Object);

        var selected = await sut.SelectBucketAsync(JobMasterConstants.BucketDefaultAllowDiscrepancy, JobRecordPriority.High, "lane");

        selected.Should().NotBeNull();
        selected!.Id.Should().Be("b1");

        cache.Verify(x => x.Set(
            new JobMasterInMemoryKeys(clusterId).AllBuckets(),
            It.Is<List<BucketRecord>>(lst => lst.Select(x => x.Id).OrderBy(x => x).SequenceEqual(new[] { "b1", "b2", "b3" })),
            null), Times.Once);

        selector.Verify(x => x.Select(It.Is<IList<BucketRecord>>(lst => lst.Count == 1 && lst[0].Id == "b1")), Times.Once);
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

    private static Mock<IMasterDistributedLockerService> NewLockerMock(JobMasterClusterConnectionConfig cfg)
    {
        var m = new Mock<IMasterDistributedLockerService>(MockBehavior.Loose);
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

    private static Mock<IMasterClusterConfigurationService> NewMasterClusterConfigurationMock(JobMasterClusterConnectionConfig cfg)
    {
        var m = new Mock<IMasterClusterConfigurationService>(MockBehavior.Loose);
        m.SetupGet(x => x.ClusterConnConfig).Returns(cfg);
        return m;
    }

    private static Mock<IJobMasterInMemoryCache> NewCacheMock()
        => new(MockBehavior.Loose);

    private static Mock<IBucketSelectorAlgorithm> NewSelectorMock()
        => new(MockBehavior.Loose);
}
