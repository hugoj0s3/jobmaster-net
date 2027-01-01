using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Services;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;

namespace JobMaster.UnitTests.Services;

public class JobMasterSchedulerClusterAwareTests
{
    [Fact]
    public void Schedule_WhenBucketAvailable_ShouldAssignAndDispatchToAgent()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfigWithActiveAgent(clusterId, agentName: "a");

        var agentConnId = new AgentConnectionIdRecord(clusterId, "a");
        var bucket = new BucketRecord
        {
            ClusterId = clusterId,
            Id = $"{clusterId}.bucket",
            Name = $"{clusterId}.bucket",
            AgentConnectionId = agentConnId.IdValue,
            AgentWorkerId = "w",
            Status = BucketRecordStatus.Active,
            Priority = JobRecordPriority.Medium,
        };

        var dispatcher = new Mock<IAgentJobsDispatcherService>(MockBehavior.Strict);
        var buckets = new Mock<IMasterBucketsService>(MockBehavior.Strict);
        var jobs = new Mock<IMasterJobsService>(MockBehavior.Strict);
        var recurs = new Mock<IMasterRecurringSchedulesService>(MockBehavior.Strict);
        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Strict);
        var masterConfig = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);

        masterConfig.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)
        {
            ClusterMode = ClusterMode.Active,
            MaxMessageByteSize = 1024 * 1024
        }));
        
        buckets
            .Setup(x => x.SelectBucket(JobRecordPriority.Medium, null))
            .Returns(bucket);

        dispatcher
            .Setup(x => x.PushSavePendingJob(It.Is<JobRecord>(m =>
                m.ClusterId == clusterId &&
                m.BucketId == bucket.Id &&
                m.AgentWorkerId == bucket.AgentWorkerId &&
                m.AgentConnectionId != null &&
                m.AgentConnectionId == agentConnId.IdValue), It.IsAny<OperationThrottler>()))
            .Returns("job-id-1")
            .Verifiable();

        var sut = new JobMasterSchedulerClusterAware(
            clusterConfig,
            dispatcher.Object,
            buckets.Object,
            jobs.Object,
            recurs.Object,
            locker.Object,
            masterConfig.Object,
            new Mock<IMasterSignalService>(MockBehavior.Strict).Object,
            new Mock<IJobMasterLogger>().Object,
            SdkClassifier(clusterConfig));

        var job = NewJob(clusterId);

        var result = sut.Schedule(job);

        result.Should().BeSameAs(bucket);
        dispatcher.Verify();
        buckets.Verify();
        jobs.Verify(x => x.Add(It.IsAny<JobRecord>()), Times.Never);
    }

    [Fact]
    public void Schedule_WhenBucketMissing_ShouldHoldOnMaster_AndAdd()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfigWithActiveAgent(clusterId, agentName: "a");

        var dispatcher = new Mock<IAgentJobsDispatcherService>(MockBehavior.Strict);
        var buckets = new Mock<IMasterBucketsService>(MockBehavior.Strict);
        var jobs = new Mock<IMasterJobsService>(MockBehavior.Strict);
        var recurs = new Mock<IMasterRecurringSchedulesService>(MockBehavior.Strict);
        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Strict);
        var masterConfig = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);

        masterConfig.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)
        {
            ClusterMode = ClusterMode.Active,
            MaxMessageByteSize = 1024 * 1024
        }));

        buckets
            .Setup(x => x.SelectBucket(JobRecordPriority.Medium, null))
            .Returns(() => null);

        jobs
            .Setup(x => x.Add(It.Is<JobRecord>(m => m.Status == JobRecordStatus.OnMaster)))
            .Verifiable();

        var sut = new JobMasterSchedulerClusterAware(
            clusterConfig,
            dispatcher.Object,
            buckets.Object,
            jobs.Object,
            recurs.Object,
            locker.Object,
            masterConfig.Object,
            new Mock<IMasterSignalService>(MockBehavior.Strict).Object,
            new Mock<IJobMasterLogger>().Object,
            SdkClassifier(clusterConfig));

        var job = NewJob(clusterId);

        var result = sut.Schedule(job);

        result.Should().BeNull();
        jobs.Verify();
        dispatcher.Verify(x => x.PushSavePendingJob(It.IsAny<JobRecord>(), It.IsAny<OperationThrottler>()), Times.Never);
    }

    [Fact]
    public async Task ScheduleAsync_WhenClusterModeArchived_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfigWithActiveAgent(clusterId, agentName: "a");

        var dispatcher = new Mock<IAgentJobsDispatcherService>(MockBehavior.Strict);
        var buckets = new Mock<IMasterBucketsService>(MockBehavior.Strict);
        var jobs = new Mock<IMasterJobsService>(MockBehavior.Strict);
        var recurs = new Mock<IMasterRecurringSchedulesService>(MockBehavior.Strict);
        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Strict);
        var masterConfig = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);

        masterConfig.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)
        {
            ClusterMode = ClusterMode.Archived,
        }));

        var sut = new JobMasterSchedulerClusterAware(
            clusterConfig,
            dispatcher.Object,
            buckets.Object,
            jobs.Object,
            recurs.Object,
            locker.Object,
            masterConfig.Object,
            new Mock<IMasterSignalService>(MockBehavior.Strict).Object,
            new Mock<IJobMasterLogger>().Object,
            SdkClassifier(clusterConfig));

        var act = () => sut.ScheduleAsync(NewJob(clusterId));

        await act.Should().ThrowAsync<InvalidOperationException>()
            .WithMessage("Cluster mode is archived");
    }

    [Fact]
    public async Task ScheduleAsync_WhenClusterModeMigrating_ShouldHoldOnMaster_AndAddAsync()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfigWithActiveAgent(clusterId, agentName: "a");

        var dispatcher = new Mock<IAgentJobsDispatcherService>(MockBehavior.Strict);
        var buckets = new Mock<IMasterBucketsService>(MockBehavior.Strict);
        var jobs = new Mock<IMasterJobsService>(MockBehavior.Strict);
        var recurs = new Mock<IMasterRecurringSchedulesService>(MockBehavior.Strict);
        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Strict);
        var masterConfig = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);

        masterConfig.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)
        {
            ClusterMode = ClusterMode.Migrating,
            MaxMessageByteSize = 1024 * 1024
        }));

        buckets
            .Setup(x => x.SelectBucketAsync(JobRecordPriority.Medium, null))
            .ReturnsAsync(new BucketRecord
            {
                ClusterId = clusterId,
                Id = $"{clusterId}.bucket",
                Name = $"{clusterId}.bucket",
                AgentConnectionId = new AgentConnectionIdRecord(clusterId, "a").IdValue,
                AgentWorkerId = "w",
                Status = BucketRecordStatus.Active,
                Priority = JobRecordPriority.Medium,
            });

        jobs
            .Setup(x => x.AddAsync(It.Is<JobRecord>(m => m.Status == JobRecordStatus.OnMaster)))
            .Returns(Task.CompletedTask)
            .Verifiable();

        var sut = new JobMasterSchedulerClusterAware(
            clusterConfig,
            dispatcher.Object,
            buckets.Object,
            jobs.Object,
            recurs.Object,
            locker.Object,
            masterConfig.Object,
            new Mock<IMasterSignalService>(MockBehavior.Strict).Object,
            new Mock<IJobMasterLogger>().Object,
            SdkClassifier(clusterConfig));

        var result = await sut.ScheduleAsync(NewJob(clusterId));

        result.Should().BeNull();
        jobs.Verify();
        dispatcher.Verify(x => x.PushSavePendingJobAsync(It.IsAny<JobRecord>(), It.IsAny<OperationThrottler>()), Times.Never);
    }

    [Fact]
    public void Schedule_WhenHoldingOnMaster_AndEstimatedSizeExceedsMax_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfigWithActiveAgent(clusterId, agentName: "a");

        var dispatcher = new Mock<IAgentJobsDispatcherService>(MockBehavior.Strict);
        var buckets = new Mock<IMasterBucketsService>(MockBehavior.Strict);
        var jobs = new Mock<IMasterJobsService>(MockBehavior.Strict);
        var recurs = new Mock<IMasterRecurringSchedulesService>(MockBehavior.Strict);
        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Strict);
        var masterConfig = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);

        masterConfig.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)
        {
            ClusterMode = ClusterMode.Active,
            MaxMessageByteSize = 1
        }));

        buckets
            .Setup(x => x.SelectBucket(JobRecordPriority.Medium, null))
            .Returns(() => null);

        var sut = new JobMasterSchedulerClusterAware(
            clusterConfig,
            dispatcher.Object,
            buckets.Object,
            jobs.Object,
            recurs.Object,
            locker.Object,
            masterConfig.Object,
            new Mock<IMasterSignalService>(MockBehavior.Strict).Object,
            new Mock<IJobMasterLogger>().Object,
            SdkClassifier(clusterConfig));

        var act = () => sut.Schedule(NewJob(clusterId));

        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void ScheduleRecurring_WhenHoldingOnMaster_AndEstimatedSizeExceedsMax_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfigWithActiveAgent(clusterId, agentName: "a");

        var dispatcher = new Mock<IAgentJobsDispatcherService>(MockBehavior.Strict);
        var buckets = new Mock<IMasterBucketsService>(MockBehavior.Strict);
        var jobs = new Mock<IMasterJobsService>(MockBehavior.Strict);
        var recurs = new Mock<IMasterRecurringSchedulesService>(MockBehavior.Strict);
        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Strict);
        var masterConfig = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);

        masterConfig.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)
        {
            ClusterMode = ClusterMode.Active,
            MaxMessageByteSize = 1
        }));

        buckets
            .Setup(x => x.SelectBucket(JobRecordPriority.Medium, null))
            .Returns(() => null);

        var sut = new JobMasterSchedulerClusterAware(
            clusterConfig,
            dispatcher.Object,
            buckets.Object,
            jobs.Object,
            recurs.Object,
            locker.Object,
            masterConfig.Object,
            new Mock<IMasterSignalService>(MockBehavior.Strict).Object,
            new Mock<IJobMasterLogger>().Object,
            SdkClassifier(clusterConfig));

        var raw = new RecurringScheduleRecord(clusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobDefinitionId = "def",
            MsgData = "{}",
            CreatedAt = DateTime.UtcNow,
            Priority = JobRecordPriority.Medium
        };

        var act = () => sut.Schedule(raw);

        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void Schedule_WhenClusterModeArchived_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfigWithActiveAgent(clusterId, agentName: "a");

        var dispatcher = new Mock<IAgentJobsDispatcherService>(MockBehavior.Strict);
        var buckets = new Mock<IMasterBucketsService>(MockBehavior.Strict);
        var jobs = new Mock<IMasterJobsService>(MockBehavior.Strict);
        var recurs = new Mock<IMasterRecurringSchedulesService>(MockBehavior.Strict);
        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Strict);
        var masterConfig = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);

        masterConfig.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)
        {
            ClusterMode = ClusterMode.Archived,
        }));

        var sut = new JobMasterSchedulerClusterAware(
            clusterConfig,
            dispatcher.Object,
            buckets.Object,
            jobs.Object,
            recurs.Object,
            locker.Object,
            masterConfig.Object,
            new Mock<IMasterSignalService>(MockBehavior.Strict).Object,
            new Mock<IJobMasterLogger>().Object,
            SdkClassifier(clusterConfig));

        var act = () => sut.Schedule(NewJob(clusterId));

        act.Should().Throw<InvalidOperationException>()
            .WithMessage("Cluster mode is archived");
    }

    [Fact]
    public void Schedule_WhenClusterModeMigrating_ShouldHoldOnMaster_AndAdd()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfigWithActiveAgent(clusterId, agentName: "a");

        var dispatcher = new Mock<IAgentJobsDispatcherService>(MockBehavior.Strict);
        var buckets = new Mock<IMasterBucketsService>(MockBehavior.Strict);
        var jobs = new Mock<IMasterJobsService>(MockBehavior.Strict);
        var recurs = new Mock<IMasterRecurringSchedulesService>(MockBehavior.Strict);
        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Strict);
        var masterConfig = new Mock<IMasterClusterConfigurationService>(MockBehavior.Strict);

        masterConfig.Setup(x => x.Get()).Returns(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId)
        {
            ClusterMode = ClusterMode.Migrating,
            MaxMessageByteSize = 1024 * 1024
        }));

        buckets
            .Setup(x => x.SelectBucket(JobRecordPriority.Medium, null))
            .Returns(new BucketRecord
            {
                ClusterId = clusterId,
                Id = $"{clusterId}.bucket",
                Name = $"{clusterId}.bucket",
                AgentConnectionId = new AgentConnectionIdRecord(clusterId, "a").IdValue,
                AgentWorkerId = "w",
                Status = BucketRecordStatus.Active,
                Priority = JobRecordPriority.Medium,
            });

        jobs
            .Setup(x => x.Add(It.Is<JobRecord>(m => m.Status == JobRecordStatus.OnMaster)))
            .Verifiable();

        var sut = new JobMasterSchedulerClusterAware(
            clusterConfig,
            dispatcher.Object,
            buckets.Object,
            jobs.Object,
            recurs.Object,
            locker.Object,
            masterConfig.Object,
            new Mock<IMasterSignalService>(MockBehavior.Strict).Object,
            new Mock<IJobMasterLogger>().Object,
            SdkClassifier(clusterConfig));

        var result = sut.Schedule(NewJob(clusterId));

        result.Should().BeNull();
        jobs.Verify();
        dispatcher.Verify(x => x.PushSavePendingJob(It.IsAny<JobRecord>(), It.IsAny<OperationThrottler>()), Times.Never);
    }

    [Fact]
    public async Task ScheduleAsyncRecurring_WhenBucketAvailable_ReturnsBucket()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var bucket = NewBucket(clusterId);
        mocks.Buckets
            .Setup(x => x.SelectBucketAsync(JobRecordPriority.Medium, null))
            .ReturnsAsync(bucket);
        mocks.Dispatcher
            .Setup(x => x.PushSavePendingRecurAsync(It.IsAny<RecurringScheduleRecord>(), It.IsAny<OperationThrottler>()))
            .ReturnsAsync("recur-id");

        var result = await mocks.CreateSut().ScheduleAsync(NewRecurring(clusterId));

        result.Should().BeSameAs(bucket);
    }

    [Fact]
    public async Task ScheduleAsyncRecurring_WhenBucketMissing_AddsActiveOnMaster_AndReturnsNull()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        mocks.Buckets
            .Setup(x => x.SelectBucketAsync(JobRecordPriority.Medium, null))
            .ReturnsAsync((BucketRecord?)null);
        mocks.Recurs
            .Setup(x => x.AddAsync(It.Is<RecurringScheduleRecord>(m => m.Status == RecurringScheduleRecordStatus.Active)))
            .Returns(Task.CompletedTask)
            .Verifiable();

        var result = await mocks.CreateSut().ScheduleAsync(NewRecurring(clusterId));

        result.Should().BeNull();
        mocks.Recurs.Verify();
    }

    [Fact]
    public async Task ConfirmJobsOnMasterAsync_MarksHeldOnMaster_AndSucceedsWhenAllInserted()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var jobList = new List<JobRecord> { NewJob(clusterId), NewJob(clusterId) };
        mocks.Jobs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<JobRecord>>()))
            .ReturnsAsync((IList<JobRecord> batch) => Statuses(inserted: batch.Select(j => j.Id)));

        await mocks.CreateSut().ConfirmJobsOnMasterAsync(jobList);

        jobList.Should().OnlyContain(j => j.Status == JobRecordStatus.OnMaster);
    }

    [Fact]
    public async Task ConfirmJobsOnMasterAsync_WhenNotInsertedButAlreadyOnMaster_Succeeds()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var inserted = NewJob(clusterId);
        var alreadyThere = NewJob(clusterId);
        mocks.Jobs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<JobRecord>>()))
            .ReturnsAsync(Statuses(inserted: new[] { inserted.Id }, alreadyInserted: new[] { alreadyThere.Id }));

        var act = () => mocks.CreateSut().ConfirmJobsOnMasterAsync(new List<JobRecord> { inserted, alreadyThere });

        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task ConfirmJobsOnMasterAsync_WhenNeitherInsertedNorOnMaster_Throws()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var missing = NewJob(clusterId);
        mocks.Jobs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<JobRecord>>()))
            .ReturnsAsync(Statuses(unknown: new[] { missing.Id }));

        var act = () => mocks.CreateSut().ConfirmJobsOnMasterAsync(new List<JobRecord> { missing });

        (await act.Should().ThrowAsync<InvalidOperationException>())
            .Which.Message.Should().Contain(missing.Id.ToBase64());
    }

    [Fact]
    public async Task ConfirmJobsOnMasterAsync_PartitionsByMasterMaxBatchSize()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var maxBatchSize = OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(clusterId);
        var jobList = Enumerable.Range(0, maxBatchSize * 2 + 1).Select(_ => NewJob(clusterId)).ToList();
        var batches = new List<IList<JobRecord>>();
        mocks.Jobs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<JobRecord>>()))
            .Callback<IList<JobRecord>>(batches.Add)
            .ReturnsAsync((IList<JobRecord> batch) => Statuses(inserted: batch.Select(j => j.Id)));

        await mocks.CreateSut().ConfirmJobsOnMasterAsync(jobList);

        batches.Should().HaveCount(3);
        batches.Should().OnlyContain(b => b.Count <= maxBatchSize);
        batches.SelectMany(b => b).Should().BeEquivalentTo(jobList);
    }

    [Fact]
    public async Task ConfirmJobsOnMasterAsync_WhenClusterArchived_ThrowsWithoutWriting()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Archived); // strict mocks: any write fails the test

        var act = () => mocks.CreateSut().ConfirmJobsOnMasterAsync(new List<JobRecord> { NewJob(clusterId) });

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("Cluster mode is archived");
    }

    [Fact]
    public async Task ConfirmRecurringSchedulesOnMasterAsync_MarksActive_AndInserts()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var schedules = new List<RecurringScheduleRecord> { NewRecurring(clusterId), NewRecurring(clusterId) };
        mocks.Recurs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<RecurringScheduleRecord>>()))
            .ReturnsAsync((IList<RecurringScheduleRecord> batch) => Statuses(inserted: batch.Select(s => s.Id)));

        await mocks.CreateSut().ConfirmRecurringSchedulesOnMasterAsync(schedules);

        schedules.Should().OnlyContain(s => s.Status == RecurringScheduleRecordStatus.Active);
    }

    [Fact]
    public async Task ConfirmRecurringSchedulesOnMasterAsync_WhenNeitherInsertedNorOnMaster_Throws()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var alreadyThere = NewRecurring(clusterId);
        var missing = NewRecurring(clusterId);
        mocks.Recurs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<RecurringScheduleRecord>>()))
            .ReturnsAsync(Statuses(alreadyInserted: new[] { alreadyThere.Id }, unknown: new[] { missing.Id }));

        var act = () => mocks.CreateSut().ConfirmRecurringSchedulesOnMasterAsync(
            new List<RecurringScheduleRecord> { alreadyThere, missing });

        var thrown = await act.Should().ThrowAsync<InvalidOperationException>();
        thrown.Which.Message.Should().Contain(missing.Id.ToBase64()).And.NotContain(alreadyThere.Id.ToBase64());
    }

    [Fact]
    public async Task ConfirmRecurringSchedulesOnMasterAsync_WhenClusterArchived_ThrowsWithoutWriting()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Archived);

        var act = () => mocks.CreateSut().ConfirmRecurringSchedulesOnMasterAsync(
            new List<RecurringScheduleRecord> { NewRecurring(clusterId) });

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("Cluster mode is archived");
    }

    [Fact]
    public void CancelJob_PersistsWithSyncUpdate_BeforeReturning()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = NewJob(clusterId);
        job.Status = JobRecordStatus.OnMaster;
        job.ScheduledAt = DateTime.UtcNow.AddHours(1); // outside the onboarding window
        job.NextPlanExecutionAt = job.ScheduledAt;
        mocks.Jobs.Setup(x => x.Get(job.Id)).Returns(job);
        mocks.Jobs
            .Setup(x => x.Update(It.Is<JobRecord>(m => m.Id == job.Id && m.Status == JobRecordStatus.Cancelled), null, null))
            .Verifiable();

        mocks.CreateSut().CancelJob(job.Id).Should().BeTrue();

        mocks.Jobs.Verify();
        mocks.Jobs.Verify(x => x.UpdateAsync(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler?>()), Times.Never);
    }

    [Fact]
    public async Task InsertCancelledJobAsync_InsertsItCancelled_WithoutBucket()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = NewJob(clusterId);
        job.AssignSavePendingJobToBucket(NewBucket(clusterId));
        IList<JobRecord>? sent = null;
        mocks.Jobs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<JobRecord>>()))
            .Callback<IList<JobRecord>>(batch => sent = batch)
            .ReturnsAsync(Statuses(inserted: new[] { job.Id }));

        (await mocks.CreateSut().InsertCancelledJobAsync(job)).Should().BeTrue();

        var row = sent.Should().ContainSingle().Subject;
        row.Status.Should().Be(JobRecordStatus.Cancelled);
        row.BucketId.Should().BeNull();
        row.AgentConnectionId.Should().BeNull();
        row.AgentWorkerId.Should().BeNull();
        row.NextPlanExecutionAt.Should().BeNull();
        row.FinalizedAt.Should().NotBeNull();
    }

    [Fact]
    public async Task InsertCancelledJobAsync_WhenAlreadyOnMaster_ReturnsFalse()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = NewJob(clusterId);
        mocks.Jobs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<JobRecord>>()))
            .ReturnsAsync(Statuses(alreadyInserted: new[] { job.Id }));

        (await mocks.CreateSut().InsertCancelledJobAsync(job)).Should().BeFalse();
    }

    [Fact]
    public async Task InsertCancelledJobAsync_WhenClusterArchived_StillInsertsItCancelled()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Archived);
        var job = NewJob(clusterId);
        mocks.Jobs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.Is<IList<JobRecord>>(l => l.Single().Status == JobRecordStatus.Cancelled)))
            .ReturnsAsync(Statuses(inserted: new[] { job.Id }));

        (await mocks.CreateSut().InsertCancelledJobAsync(job)).Should().BeTrue();
    }

    [Fact]
    public async Task InsertCancelledRecurringScheduleAsync_InsertsItCanceled()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var schedule = NewRecurring(clusterId);
        schedule.AssignPendingRecurringScheduleToBucket(NewBucket(clusterId));
        IList<RecurringScheduleRecord>? sent = null;
        mocks.Recurs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<RecurringScheduleRecord>>()))
            .Callback<IList<RecurringScheduleRecord>>(batch => sent = batch)
            .ReturnsAsync(Statuses(inserted: new[] { schedule.Id }));

        (await mocks.CreateSut().InsertCancelledRecurringScheduleAsync(schedule)).Should().BeTrue();

        var row = sent.Should().ContainSingle().Subject;
        row.Status.Should().Be(RecurringScheduleRecordStatus.Canceled);
        row.BucketId.Should().BeNull();
        row.TerminatedAt.Should().NotBeNull();
    }

    [Fact]
    public async Task InsertCancelledRecurringScheduleAsync_WhenAlreadyOnMaster_ReturnsFalse()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var schedule = NewRecurring(clusterId);
        mocks.Recurs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.IsAny<IList<RecurringScheduleRecord>>()))
            .ReturnsAsync(Statuses(alreadyInserted: new[] { schedule.Id }));

        (await mocks.CreateSut().InsertCancelledRecurringScheduleAsync(schedule)).Should().BeFalse();
    }

    [Fact]
    public async Task InsertCancelledRecurringScheduleAsync_WhenClusterArchived_StillInsertsItCanceled()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Archived);
        var schedule = NewRecurring(clusterId);
        mocks.Recurs
            .Setup(x => x.BulkInsertIfNotExistsAsync(It.Is<IList<RecurringScheduleRecord>>(l => l.Single().Status == RecurringScheduleRecordStatus.Canceled)))
            .ReturnsAsync(Statuses(inserted: new[] { schedule.Id }));

        (await mocks.CreateSut().InsertCancelledRecurringScheduleAsync(schedule)).Should().BeTrue();
    }

    // Cancel and reschedule are a read, a rule check, then a versioned write; another writer in between (the planner
    // planning a brand-new schedule) made the cancel throw StorageVersionConflictException out of the public API (seen
    // in the matrix scenarios on NATS). The whole read-check-write now runs again through RetryVersionConflictPolicy.

    [Fact]
    public async Task CancelRecurringAsync_WhenTheWriteHitsAVersionConflict_ReadsAgainAndCancels()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var id = JobMasterRandomUtil.NewGuid4();
        mocks.Recurs.Setup(x => x.GetAsync(id)).ReturnsAsync(() => ActiveRecurring(clusterId, id));
        mocks.Recurs.SetupSequence(x => x.UpdateAsync(It.IsAny<RecurringScheduleRecord>()))
            .ThrowsAsync(new StorageVersionConflictException(id, "RecurringSchedule", "v1"))
            .Returns(Task.CompletedTask);

        (await mocks.CreateSut().CancelRecurringAsync(id)).Should().BeTrue();

        mocks.Recurs.Verify(x => x.GetAsync(id), Times.Exactly(2));
        mocks.Recurs.Verify(x => x.UpdateAsync(It.Is<RecurringScheduleRecord>(s => s.Status == RecurringScheduleRecordStatus.Canceled)), Times.Exactly(2));
    }

    [Fact]
    public async Task CancelRecurringAsync_WhenItEndedBeforeTheRetry_ReturnsFalse()
    {
        // The retry decides on the current state: a schedule that became final meanwhile isn't cancelled.
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var id = JobMasterRandomUtil.NewGuid4();
        var ended = ActiveRecurring(clusterId, id);
        ended.Status = RecurringScheduleRecordStatus.Canceled;
        mocks.Recurs.SetupSequence(x => x.GetAsync(id))
            .ReturnsAsync(ActiveRecurring(clusterId, id))
            .ReturnsAsync(ended);
        mocks.Recurs.Setup(x => x.UpdateAsync(It.IsAny<RecurringScheduleRecord>()))
            .ThrowsAsync(new StorageVersionConflictException(id, "RecurringSchedule", "v1"));

        (await mocks.CreateSut().CancelRecurringAsync(id)).Should().BeFalse();

        mocks.Recurs.Verify(x => x.UpdateAsync(It.IsAny<RecurringScheduleRecord>()), Times.Once);
    }

    [Fact]
    public async Task CancelRecurringAsync_WhenEveryAttemptConflicts_Throws()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var id = JobMasterRandomUtil.NewGuid4();
        mocks.Recurs.Setup(x => x.GetAsync(id)).ReturnsAsync(() => ActiveRecurring(clusterId, id));
        mocks.Recurs.Setup(x => x.UpdateAsync(It.IsAny<RecurringScheduleRecord>()))
            .ThrowsAsync(new StorageVersionConflictException(id, "RecurringSchedule", "v1"));

        var act = () => mocks.CreateSut().CancelRecurringAsync(id);

        await act.Should().ThrowAsync<StorageVersionConflictException>();
        mocks.Recurs.Verify(x => x.UpdateAsync(It.IsAny<RecurringScheduleRecord>()), Times.Exactly(4), "the first attempt plus 3 retries");
    }

    [Fact]
    public async Task RescheduleAsync_WhenTheWriteHitsAVersionConflict_ReadsAgainAndReschedules()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var id = JobMasterRandomUtil.NewGuid4();
        mocks.Jobs.Setup(x => x.GetAsync(id)).ReturnsAsync(() => SucceededJob(clusterId, id));
        mocks.Jobs.SetupSequence(x => x.UpdateAsync(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler?>()))
            .ThrowsAsync(new StorageVersionConflictException(id, "Job", "v1"))
            .Returns(Task.CompletedTask);

        (await mocks.CreateSut().RescheduleAsync(id, DateTime.UtcNow.AddHours(2))).Should().BeTrue();

        mocks.Jobs.Verify(x => x.GetAsync(id), Times.Exactly(2));
    }

    [Fact]
    public void Reschedule_WhenTheWriteHitsAVersionConflict_ReadsAgainAndReschedules()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var id = JobMasterRandomUtil.NewGuid4();
        mocks.Jobs.Setup(x => x.Get(id)).Returns(() => SucceededJob(clusterId, id));
        mocks.Jobs.SetupSequence(x => x.Update(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler?>()))
            .Throws(new StorageVersionConflictException(id, "Job", "v1"))
            .Pass();

        mocks.CreateSut().Reschedule(id, DateTime.UtcNow.AddHours(2)).Should().BeTrue();

        mocks.Jobs.Verify(x => x.Get(id), Times.Exactly(2));
    }

    [Fact]
    public async Task CancelJobAsync_WhenTheWriteHitsAVersionConflict_ReadsAgainAndCancels()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var id = JobMasterRandomUtil.NewGuid4();
        mocks.Jobs.Setup(x => x.GetAsync(id)).ReturnsAsync(() => HeldJob(clusterId, id));
        mocks.Jobs.SetupSequence(x => x.UpdateAsync(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler?>()))
            .ThrowsAsync(new StorageVersionConflictException(id, "Job", "v1"))
            .Returns(Task.CompletedTask);

        (await mocks.CreateSut().CancelJobAsync(id)).Should().BeTrue();

        mocks.Jobs.Verify(x => x.GetAsync(id), Times.Exactly(2));
    }

    [Fact]
    public void CancelRecurring_WhenTheWriteHitsAVersionConflict_ReadsAgainAndCancels()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var id = JobMasterRandomUtil.NewGuid4();
        mocks.Recurs.Setup(x => x.Get(id)).Returns(() => ActiveRecurring(clusterId, id));
        mocks.Recurs.SetupSequence(x => x.Update(It.IsAny<RecurringScheduleRecord>()))
            .Throws(new StorageVersionConflictException(id, "RecurringSchedule", "v1"))
            .Pass();

        mocks.CreateSut().CancelRecurring(id).Should().BeTrue();

        mocks.Recurs.Verify(x => x.Get(id), Times.Exactly(2));
    }

    [Fact]
    public void CancelJob_WhenTheWriteHitsAVersionConflict_ReadsAgainAndCancels()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var id = JobMasterRandomUtil.NewGuid4();
        mocks.Jobs.Setup(x => x.Get(id)).Returns(() => HeldJob(clusterId, id));
        mocks.Jobs.SetupSequence(x => x.Update(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler?>()))
            .Throws(new StorageVersionConflictException(id, "Job", "v1"))
            .Pass();

        mocks.CreateSut().CancelJob(id).Should().BeTrue();

        mocks.Jobs.Verify(x => x.Get(id), Times.Exactly(2));
    }

    [Fact]
    public async Task TryAbortJobAsync_WhenTheJobIsNotFound_ReturnsNotFound()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var id = JobMasterRandomUtil.NewGuid4();
        mocks.Jobs.Setup(x => x.GetAsync(id)).ReturnsAsync((JobRecord?)null);

        var result = await mocks.CreateSut().TryAbortJobAsync(id);

        result.Should().Be(JobAbortRecordResult.NotFound);
    }

    [Fact]
    public async Task TryAbortJobAsync_WhenTheJobCanStillBeCancelled_ReturnsNotAccepted_WithoutASignal()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var id = JobMasterRandomUtil.NewGuid4();
        mocks.Jobs.Setup(x => x.GetAsync(id)).ReturnsAsync(HeldJob(clusterId, id));

        var result = await mocks.CreateSut().TryAbortJobAsync(id);

        result.Should().Be(JobAbortRecordResult.NotAccepted);
    }

    [Theory]
    [InlineData(JobRecordStatus.Succeeded)]
    [InlineData(JobRecordStatus.Failed)]
    [InlineData(JobRecordStatus.Cancelled)]
    [InlineData(JobRecordStatus.Aborted)]
    public async Task TryAbortJobAsync_WhenTheJobHasEnded_ReturnsNotAccepted_WithoutASignal(JobRecordStatus status)
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = NewJob(clusterId);
        job.Status = status;
        mocks.Jobs.Setup(x => x.GetAsync(job.Id)).ReturnsAsync(job);

        var result = await mocks.CreateSut().TryAbortJobAsync(job.Id);

        result.Should().Be(JobAbortRecordResult.NotAccepted);
    }

    [Theory]
    [InlineData(JobRecordStatus.Processing, true)]
    [InlineData(JobRecordStatus.Queued, true)]
    [InlineData(JobRecordStatus.Onboarded, true)]
    [InlineData(JobRecordStatus.OnMaster, true)] // due now: inside the onboarding window, too late to cancel
    [InlineData(JobRecordStatus.Processing, false)] // a signal already pending: the abort is already requested
    public async Task TryAbortJobAsync_WhenTooLateToCancel_SendsTheSignalForThisRun_AndReturnsAccepted(JobRecordStatus status, bool saved)
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = NewJob(clusterId);
        job.Status = status;
        mocks.Jobs.Setup(x => x.GetAsync(job.Id)).ReturnsAsync(job);
        var resourceId = JobAbortSignals.ResourceId(job.Id);
        mocks.Signals
            .Setup(x => x.SendAsync(SignalType.JobAbort, resourceId, It.Is<IDictionary<string, string>>(d =>
                d[JobAbortSignals.ScheduledAtKey] == JobAbortSignals.Data(job.ScheduledAt)[JobAbortSignals.ScheduledAtKey])))
            .ReturnsAsync(saved)
            .Verifiable();

        var result = await mocks.CreateSut().TryAbortJobAsync(job.Id);

        result.Should().Be(JobAbortRecordResult.Accepted);
        mocks.Signals.Verify();
    }

    [Fact]
    public async Task RescheduleAsync_AJobFinishedInThePast_ToATimeInThePast_IsRescheduled()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = FinishedAnHourAgo(clusterId, mocks);
        var scheduledAt = DateTime.UtcNow.AddMinutes(-2); // run again as soon as possible

        var result = await mocks.CreateSut().RescheduleAsync(job.Id, scheduledAt);

        result.Should().BeTrue();
        VerifyRescheduledTo(mocks, scheduledAt, Times.Once());
    }

    [Fact]
    public async Task RescheduleAsync_5sAfterThePreviousRun_IsRescheduled()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = FinishedAnHourAgo(clusterId, mocks);
        var scheduledAt = job.ScheduledAt.AddSeconds(5);

        var result = await mocks.CreateSut().RescheduleAsync(job.Id, scheduledAt);

        result.Should().BeTrue();
        VerifyRescheduledTo(mocks, scheduledAt, Times.Once());
    }

    [Theory]
    [InlineData(4)] // under 5 s after the previous run: an abort signal of that run could match it
    [InlineData(-10)] // before the previous run
    public async Task RescheduleAsync_LessThan5sAfterThePreviousRun_Throws_AndWritesNothing(int secondsAfterPreviousRun)
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = FinishedAnHourAgo(clusterId, mocks);
        var scheduledAt = job.ScheduledAt.AddSeconds(secondsAfterPreviousRun);
        var earliest = job.ScheduledAt.AddSeconds(5);

        var act = () => mocks.CreateSut().RescheduleAsync(job.Id, scheduledAt);

        (await act.Should().ThrowAsync<ArgumentException>())
            .Which.Message.Should().Contain(earliest.ToString("O"));
        mocks.Jobs.Verify(x => x.UpdateAsync(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler?>()), Times.Never);
    }

    [Fact]
    public async Task RescheduleAsync_DeletesTheJobsAbortSignal_BeforeTheSave()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = FinishedAnHourAgo(clusterId, mocks);
        var resourceId = JobAbortSignals.ResourceId(job.Id);
        var calls = new List<string>();
        mocks.Signals.Setup(x => x.DeleteAsync(SignalType.JobAbort, resourceId, It.IsAny<string>()))
            .Callback(() => calls.Add("delete signal"))
            .Returns(Task.CompletedTask);
        mocks.Jobs.Setup(x => x.UpdateAsync(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler?>()))
            .Callback(() => calls.Add("save job"))
            .Returns(Task.CompletedTask);

        (await mocks.CreateSut().RescheduleAsync(job.Id, DateTime.UtcNow)).Should().BeTrue();

        calls.Should().Equal("delete signal", "save job");
    }

    [Fact]
    public void Reschedule_DeletesTheJobsAbortSignal_BeforeTheSave()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = NewJob(clusterId);
        job.ScheduledAt = DateTime.UtcNow.AddHours(-1);
        job.MarkAsSucceeded();
        mocks.Jobs.Setup(x => x.Get(job.Id)).Returns(job);
        var resourceId = JobAbortSignals.ResourceId(job.Id);
        var calls = new List<string>();
        mocks.Signals.Setup(x => x.Delete(SignalType.JobAbort, resourceId, It.IsAny<string>()))
            .Callback(() => calls.Add("delete signal"));
        mocks.Jobs.Setup(x => x.Update(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler?>()))
            .Callback(() => calls.Add("save job"));

        mocks.CreateSut().Reschedule(job.Id, DateTime.UtcNow).Should().BeTrue();

        calls.Should().Equal("delete signal", "save job");
    }

    [Fact]
    public async Task RescheduleAsync_WhenTheTimeIsRefused_KeepsTheAbortSignal()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = FinishedAnHourAgo(clusterId, mocks);

        var act = () => mocks.CreateSut().RescheduleAsync(job.Id, job.ScheduledAt);

        await act.Should().ThrowAsync<ArgumentException>();
        mocks.Signals.Verify(x => x.DeleteAsync(It.IsAny<SignalType>(), It.IsAny<string>(), It.IsAny<string>()), Times.Never);
    }

    [Fact]
    public async Task ScheduleJobAsync_SavesExactlyTheGivenValues()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        mocks.Buckets.Setup(x => x.SelectBucketAsync(JobRecordPriority.High, "emails")).ReturnsAsync((BucketRecord?)null);
        JobRecord? saved = null;
        mocks.Jobs.Setup(x => x.AddAsync(It.IsAny<JobRecord>())).Callback<JobRecord>(j => saved = j).Returns(Task.CompletedTask);
        var request = NewScheduleRequest();

        var job = await mocks.CreateSut().ScheduleJobAsync(request);

        saved.Should().BeSameAs(job);
        job.ClusterId.Should().Be(clusterId);
        job.JobDefinitionId.Should().Be("send-email");
        job.ScheduledAt.Should().Be(request.ScheduledAt);
        job.Priority.Should().Be(JobRecordPriority.High);
        job.Timeout.Should().Be(TimeSpan.FromMinutes(7));
        job.MaxNumberOfRetries.Should().Be(0);
        job.WorkerLane.Should().Be("emails");
        job.TriggerSourceType.Should().Be(JobRecordTriggerSourceType.Once);
        job.BucketId.Should().BeNull("no bucket was available, so it was stored on master");
        StorageJson.ReadValues(job.MsgData)["to"].Should().Be("a@b.c");
        StorageJson.ReadValues(job.Metadata)["tenant"].Should().Be("acme");
    }

    [Theory]
    [InlineData(0, 3)]
    [InlineData(-1, 3)]
    [InlineData(60, -1)]
    public async Task ScheduleJobAsync_WithATimeoutOfZeroOrLess_OrNegativeRetries_Throws_AndSavesNothing(int timeoutSeconds, int retries)
    {
        var mocks = new Mocks(NewClusterId(), ClusterMode.Active);
        var request = NewScheduleRequest();
        request.Timeout = TimeSpan.FromSeconds(timeoutSeconds);
        request.MaxNumberOfRetries = retries;

        var act = () => mocks.CreateSut().ScheduleJobAsync(request);

        await act.Should().ThrowAsync<ArgumentException>();
        mocks.Jobs.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task ScheduleJobAsync_WithADisabledPriority_Throws_AndSavesNothing()
    {
        var mocks = new Mocks(NewClusterId(), ClusterMode.Active);
        mocks.ClusterConfig.SetDisabledPriorities(new HashSet<JobPriority> { JobPriority.High });

        var act = () => mocks.CreateSut().ScheduleJobAsync(NewScheduleRequest());

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*High*disabled*");
        mocks.Jobs.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task ScheduleRecurringAsync_SavesTheGivenValues_AndKeepsTheOnesLeftOutNull()
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        mocks.Buckets.Setup(x => x.SelectBucketAsync(null, null)).ReturnsAsync((BucketRecord?)null);
        RecurringScheduleRecord? saved = null;
        mocks.Recurs.Setup(x => x.AddAsync(It.IsAny<RecurringScheduleRecord>()))
            .Callback<RecurringScheduleRecord>(r => saved = r)
            .Returns(Task.CompletedTask);
        var request = NewRecurringRequest();

        var schedule = await mocks.CreateSut().ScheduleRecurringAsync(request);

        saved.Should().BeSameAs(schedule);
        schedule.ClusterId.Should().Be(clusterId);
        schedule.JobDefinitionId.Should().Be("report");
        schedule.ExpressionTypeId.Should().Be("TimeSpanInterval");
        schedule.RecurringScheduleType.Should().Be(RecurringScheduleRecordType.Dynamic);
        schedule.StartAfter.Should().Be(request.StartAfter);
        schedule.EndBefore.Should().BeNull();
        schedule.MaxNumberOfRetries.Should().Be(2);
        schedule.Priority.Should().BeNull("each run takes the handler's");
        schedule.Timeout.Should().BeNull("each run takes the handler's, else the cluster's");
        schedule.WorkerLane.Should().BeNull("each run takes the handler's lane");
        schedule.BucketId.Should().BeNull("no bucket was available, so it was stored on master");
        StorageJson.ReadValues(schedule.MsgData)["region"].Should().Be("eu");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public async Task ScheduleRecurringAsync_WithABadValue_Throws_AndSavesNothing(int badCase)
    {
        var mocks = new Mocks(NewClusterId(), ClusterMode.Active);
        var request = NewRecurringRequest();
        switch (badCase)
        {
            case 0: request.ExpressionTypeId = "NoSuchType"; break;
            case 1: request.Expression = "not an interval"; break;
            case 2: request.Timeout = TimeSpan.Zero; break;
            case 3: request.MaxNumberOfRetries = -1; break;
            case 4: request.EndBefore = request.StartAfter; break;
        }

        var act = () => mocks.CreateSut().ScheduleRecurringAsync(request);

        await act.Should().ThrowAsync<ArgumentException>();
        mocks.Recurs.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task ScheduleRecurringAsync_WithADisabledPriority_Throws_AndSavesNothing()
    {
        var mocks = new Mocks(NewClusterId(), ClusterMode.Active);
        mocks.ClusterConfig.SetDisabledPriorities(new HashSet<JobPriority> { JobPriority.Low });
        var request = NewRecurringRequest();
        request.Priority = JobRecordPriority.Low;

        var act = () => mocks.CreateSut().ScheduleRecurringAsync(request);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*Low*disabled*");
        mocks.Recurs.VerifyNoOtherCalls();
    }

    private static RecurringScheduleRequestRecord NewRecurringRequest() => new()
    {
        JobDefinitionId = "report",
        ExpressionTypeId = "TimeSpanInterval",
        Expression = "00:05:00",
        MaxNumberOfRetries = 2,
        StartAfter = DateTime.UtcNow.AddHours(1),
        MsgData = new Dictionary<string, object?> { ["region"] = "eu" },
    };

    private static JobScheduleRequestRecord NewScheduleRequest() => new()
    {
        JobDefinitionId = "send-email",
        ScheduledAt = DateTime.UtcNow.AddHours(1),
        Priority = JobRecordPriority.High,
        Timeout = TimeSpan.FromMinutes(7),
        MaxNumberOfRetries = 0,
        WorkerLane = "emails",
        MsgData = new Dictionary<string, object?> { ["to"] = "a@b.c" },
        Metadata = new Dictionary<string, object?> { ["tenant"] = "acme" },
    };

    private static JobRecord FinishedAnHourAgo(string clusterId, Mocks mocks)
    {
        var job = NewJob(clusterId);
        job.ScheduledAt = DateTime.UtcNow.AddHours(-1);
        job.MarkAsSucceeded();
        mocks.Jobs.Setup(x => x.GetAsync(job.Id)).ReturnsAsync(job);
        mocks.Jobs
            .Setup(x => x.UpdateAsync(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler?>()))
            .Returns(Task.CompletedTask);
        return job;
    }

    private static void VerifyRescheduledTo(Mocks mocks, DateTime scheduledAt, Times times)
    {
        mocks.Jobs.Verify(x => x.UpdateAsync(
                It.Is<JobRecord>(j => j.ScheduledAt == scheduledAt && j.Status == JobRecordStatus.OnMaster),
                It.IsAny<JobExecutionRecord?>(),
                It.IsAny<OperationThrottler?>()),
            times);
    }

    [Theory]
    [InlineData(JobRecordStatus.Processing, JobAbortRecordResult.Accepted)]
    [InlineData(JobRecordStatus.Succeeded, JobAbortRecordResult.NotAccepted)]
    public void TryAbortJob_DecidesLikeTheAsyncOne_AndSendsWithTheSyncSend(JobRecordStatus status, JobAbortRecordResult expected)
    {
        var clusterId = NewClusterId();
        var mocks = new Mocks(clusterId, ClusterMode.Active);
        var job = NewJob(clusterId);
        job.Status = status;
        mocks.Jobs.Setup(x => x.Get(job.Id)).Returns(job);
        var resourceId = JobAbortSignals.ResourceId(job.Id);
        mocks.Signals
            .Setup(x => x.Send(SignalType.JobAbort, resourceId, It.IsAny<IDictionary<string, string>>()))
            .Returns(true);

        var result = mocks.CreateSut().TryAbortJob(job.Id);

        result.Should().Be(expected);
        var sends = expected == JobAbortRecordResult.Accepted ? Times.Once() : Times.Never();
        mocks.Signals.Verify(x => x.Send(SignalType.JobAbort, resourceId, It.IsAny<IDictionary<string, string>>()), sends);
    }

    private static RecurringScheduleRecord ActiveRecurring(string clusterId, Guid id)
    {
        var schedule = NewRecurring(clusterId);
        schedule.Id = id;
        schedule.Active();
        return schedule;
    }

    // Reschedule runs a finished job again; like cancel, not inside the onboarding window.
    private static JobRecord SucceededJob(string clusterId, Guid id)
    {
        var job = NewJob(clusterId);
        job.Id = id;
        job.Status = JobRecordStatus.Succeeded;
        job.ScheduledAt = DateTime.UtcNow.AddHours(1);
        job.NextPlanExecutionAt = job.ScheduledAt;
        return job;
    }

    private static JobRecord HeldJob(string clusterId, Guid id)
    {
        // Due in an hour: a job inside the onboarding window can't be cancelled.
        var job = NewJob(clusterId);
        job.Id = id;
        job.ScheduledAt = DateTime.UtcNow.AddHours(1);
        job.NextPlanExecutionAt = job.ScheduledAt;
        job.MarkAsHeldOnMaster();
        return job;
    }

    private static IDictionary<BulkInsertStatus, IList<Guid>> Statuses(
        IEnumerable<Guid>? inserted = null, IEnumerable<Guid>? alreadyInserted = null, IEnumerable<Guid>? unknown = null)
        => new Dictionary<BulkInsertStatus, IList<Guid>>
        {
            [BulkInsertStatus.Inserted] = (inserted ?? Array.Empty<Guid>()).ToList(),
            [BulkInsertStatus.AlreadyInserted] = (alreadyInserted ?? Array.Empty<Guid>()).ToList(),
            [BulkInsertStatus.Unknown] = (unknown ?? Array.Empty<Guid>()).ToList(),
        };

    private sealed class Mocks
    {
        private readonly JobMasterClusterConnectionConfig clusterConfig;

        public JobMasterClusterConnectionConfig ClusterConfig => clusterConfig;

        public Mock<IAgentJobsDispatcherService> Dispatcher { get; } = new(MockBehavior.Strict);
        public Mock<IMasterBucketsService> Buckets { get; } = new(MockBehavior.Strict);
        public Mock<IMasterJobsService> Jobs { get; } = new(MockBehavior.Strict);
        public Mock<IMasterRecurringSchedulesService> Recurs { get; } = new(MockBehavior.Strict);
        public Mock<IMasterDistributedLockerService> Locker { get; } = new(MockBehavior.Strict);
        public Mock<IMasterClusterConfigurationService> MasterConfig { get; } = new(MockBehavior.Strict);
        public Mock<IMasterSignalService> Signals { get; } = new(MockBehavior.Strict);

        public Mocks(string clusterId, ClusterMode mode)
        {
            clusterConfig = CreateClusterConfigWithActiveAgent(clusterId, agentName: "a");
            var model = ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId) { ClusterMode = mode, MaxMessageByteSize = 1024 * 1024 });
            MasterConfig.Setup(x => x.Get()).Returns(model);
            MasterConfig.Setup(x => x.GetFresh()).Returns(model);
            // A reschedule deletes the job's abort signal: none there unless a test says so.
            Signals.Setup(x => x.DeleteAsync(SignalType.JobAbort, It.IsAny<string>(), It.IsAny<string>())).Returns(Task.CompletedTask);
            Signals.Setup(x => x.Delete(SignalType.JobAbort, It.IsAny<string>(), It.IsAny<string>()));
        }

        public JobMasterSchedulerClusterAware CreateSut() => new(
            clusterConfig,
            Dispatcher.Object,
            Buckets.Object,
            Jobs.Object,
            Recurs.Object,
            Locker.Object,
            MasterConfig.Object,
            Signals.Object,
            new Mock<IJobMasterLogger>().Object,
            SdkClassifier(clusterConfig));
    }

    // The cluster classifier with no provider: it recognizes the Sdk storage exceptions.
    private static IClusterStorageExceptionClassifier SdkClassifier(JobMasterClusterConnectionConfig clusterConfig)
        => new ClusterStorageExceptionClassifier(clusterConfig, Array.Empty<IStorageExceptionClassifier>());

    private static BucketRecord NewBucket(string clusterId) => new()
    { ClusterId = clusterId,
        Id = $"{clusterId}.bucket",
        Name = $"{clusterId}.bucket",
        AgentConnectionId = new AgentConnectionIdRecord(clusterId, "a").IdValue,
        AgentWorkerId = "w",
        Status = BucketRecordStatus.Active,
        Priority = JobRecordPriority.Medium,
    };

    private static RecurringScheduleRecord NewRecurring(string clusterId) => new(clusterId)
    {
        Id = JobMasterRandomUtil.NewGuid4(),
        JobDefinitionId = "def",
        MsgData = "{}",
        CreatedAt = DateTime.UtcNow,
        Priority = JobRecordPriority.Medium,
    };

    private static JobRecord NewJob(string clusterId)
    {
        return new JobRecord(clusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobDefinitionId = "def",
            TriggerSourceType = JobRecordTriggerSourceType.Once,
            Priority = JobRecordPriority.Medium,
            ScheduledAt = DateTime.UtcNow,
            NextPlanExecutionAt = DateTime.UtcNow,
            Status = JobRecordStatus.PendingSave,
            Timeout = TimeSpan.FromSeconds(5),
            MaxNumberOfRetries = 0,
            MsgData = "{}",
            CreatedAt = DateTime.UtcNow,
        };
    }

    private static string NewClusterId() => JobMasterRandomUtil.NewGuid4().ToString("N");

    private static JobMasterClusterConnectionConfig CreateClusterConfigWithActiveAgent(string clusterId, string agentName)
    {
        var cfg = JobMasterClusterConnectionConfig.Create(
            clusterId: clusterId,
            repositoryTypeId: "repo",
            connectionString: "cnn",
            isDefault: false);

        cfg.AddAgentConnectionString(
            name: agentName,
            connectionString: "cnn-agent",
            repositoryTypeId: "repo-agent");

        cfg.MarkAsReady();
        return cfg;
    }
}
