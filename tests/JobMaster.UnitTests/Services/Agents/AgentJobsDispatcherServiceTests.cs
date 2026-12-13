using JobMaster.Sdk.Utils;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using Moq;
using JobMaster.Engine.Services.Agents;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Services.Agents;

public class AgentJobsDispatcherServiceTests
{
    [Fact]
    public void AddSavePendingJob_WhenJobNotAssignedToBucket_ShouldThrow()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        clusterConfig.AddAgentConnectionString("agent", "conn", "repo");
        clusterConfig.MarkAsReady();

        var factory = new Mock<IAgentComponentFactory>(MockBehavior.Strict);
        var sut = new AgentJobsDispatcherService(clusterConfig, factory.Object, new Mock<IJobMasterLogger>().Object);

        var job = new JobRecord(clusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobDefinitionId = "def",
            NextPlanExecutionAt = DateTime.UtcNow,
            ScheduledAt = DateTime.UtcNow,
            Priority = JobRecordPriority.High,
            Status = JobRecordStatus.OnMaster,
            Timeout = TimeSpan.FromSeconds(1),
            MaxNumberOfRetries = 0,
            AgentConnectionId = null,
            BucketId = null,
        };

        var act = () => sut.PushSavePendingJob(job);
        act.Should().Throw<InvalidOperationException>();

        factory.VerifyNoOtherCalls();
    }

    [Fact]
    public void AddSavePendingJob_WhenAssigned_ShouldPushToRepository()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        clusterConfig.AddAgentConnectionString("agent", "conn", "repo");
        clusterConfig.MarkAsReady();

        var agentConnId = new AgentConnectionIdRecord(clusterId, "agent");
        
        var bucketId = "b1";

        var repo = new Mock<IAgentJobsDispatcherRepository>(MockBehavior.Strict);
        repo.SetupGet(x => x.AgentRepoTypeId).Returns("repo");
        repo.SetupGet(x => x.IsPollingBasedForSaving).Returns(true);
        repo.SetupGet(x => x.IsPollingBasedForProcessing).Returns(true);
        repo.Setup(x => x.PushSavePendingJob(It.IsAny<JobRecord>()))
            .Returns("job-id-1");

        var factory = new Mock<IAgentComponentFactory>(MockBehavior.Strict);
        factory.Setup(x => x.GetRepository(It.Is<AgentConnectionIdRecord>(a => a.IdValue == agentConnId.IdValue))).Returns(repo.Object);

        var sut = new AgentJobsDispatcherService(clusterConfig, factory.Object, new Mock<IJobMasterLogger>().Object);

        var job = new JobRecord(clusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobDefinitionId = "def",
            NextPlanExecutionAt = DateTime.UtcNow,
            ScheduledAt = DateTime.UtcNow,
            Priority = JobRecordPriority.High,
            Status = JobRecordStatus.PendingSave,
            Timeout = TimeSpan.FromSeconds(1),
            MaxNumberOfRetries = 0,
            AgentConnectionId = agentConnId.IdValue,
            BucketId = bucketId,
            AgentWorkerId = "worker1",
            HostId = new JobMaster.Sdk.Models.HostIdRecord(clusterId, "testhost").IdValue,
            HostDisplayName = "testhost",
        };

        sut.PushSavePendingJob(job);

        repo.Verify(x => x.PushSavePendingJob(It.Is<JobRecord>(j => j.Id == job.Id)), Times.Once);
        factory.Verify(x => x.GetRepository(It.Is<AgentConnectionIdRecord>(a => a.IdValue == agentConnId.IdValue)), Times.Once);
        repo.Verify(x => x.PushSavePendingJob(It.Is<JobRecord>(j => j.Id == job.Id)), Times.Once);
    }

    [Fact]
    public async Task AddToProcessing_ShouldAssignToBucket_AndPushToRepository()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        clusterConfig.AddAgentConnectionString("agent", "conn", "repo");
        clusterConfig.MarkAsReady();

        var agentConnId = new AgentConnectionIdRecord(clusterId, "agent");
        var bucketId = "b1";
        var workerId = "w1";

        var repo = new Mock<IAgentJobsDispatcherRepository>(MockBehavior.Strict);
        repo.SetupGet(x => x.AgentRepoTypeId).Returns("repo");
        repo.SetupGet(x => x.IsPollingBasedForSaving).Returns(true);
        repo.SetupGet(x => x.IsPollingBasedForProcessing).Returns(true);
        repo.Setup(x => x.PushForProcessingAsync(It.IsAny<JobRecord>()))
            .ReturnsAsync("job-id-2");

        var factory = new Mock<IAgentComponentFactory>(MockBehavior.Strict);
        factory.Setup(x => x.GetRepository(It.Is<AgentConnectionIdRecord>(a => a.IdValue == agentConnId.IdValue))).Returns(repo.Object);

        var sut = new AgentJobsDispatcherService(clusterConfig, factory.Object, new Mock<IJobMasterLogger>().Object);

        var job = new JobRecord(clusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            JobDefinitionId = "def",
            NextPlanExecutionAt = DateTime.UtcNow,
            ScheduledAt = DateTime.UtcNow,
            Priority = JobRecordPriority.High,
            Status = JobRecordStatus.OnMaster,
            Timeout = TimeSpan.FromSeconds(1),
            MaxNumberOfRetries = 0,
        };

        job.AssignToBucket(new BucketRecord { ClusterId = clusterId, Id = bucketId, AgentConnectionId = agentConnId.IdValue, AgentWorkerId = workerId, HostId = new JobMaster.Sdk.Models.HostIdRecord(clusterId, "testhost").IdValue, HostDisplayName = "testhost" });

        await sut.PushForProcessingAsync(job);

        job.Status.Should().Be(JobRecordStatus.InBucket);
        job.BucketId.Should().Be(bucketId);
        job.AgentWorkerId.Should().Be(workerId);
        job.AgentConnectionId.Should().NotBeNull();
        job.AgentConnectionId.Should().Be(agentConnId.IdValue);

        repo.Verify(x => x.PushForProcessingAsync(It.Is<JobRecord>(j => j.Id == job.Id && j.BucketId == bucketId)), Times.Once);
        factory.Verify(x => x.GetRepository(It.Is<AgentConnectionIdRecord>(a => a.IdValue == agentConnId.IdValue)), Times.Once);
    }

    [Fact]
    public async Task BulkAddSavePendingJobAsync_ShouldPushWholePartitionInOneCall()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);
        clusterConfig.AddAgentConnectionString("agent", "conn", "repo");
        clusterConfig.MarkAsReady();

        var agentConnId = new AgentConnectionIdRecord(clusterId, "agent");
        var bucketId = "b1";

        var repo = new Mock<IAgentJobsDispatcherRepository>(MockBehavior.Strict);
        repo.SetupGet(x => x.AgentRepoTypeId).Returns("repo");
        repo.SetupGet(x => x.IsPollingBasedForSaving).Returns(true);
        repo.SetupGet(x => x.IsPollingBasedForProcessing).Returns(true);

        repo.Setup(x => x.BulkPushSavePendingJobAsync(bucketId, It.IsAny<IList<JobRecord>>()))
            .ReturnsAsync(() => new List<string>(new[] { "job-id-1", "job-id-2" }));

        var factory = new Mock<IAgentComponentFactory>(MockBehavior.Strict);
        factory.Setup(x => x.GetRepository(It.Is<AgentConnectionIdRecord>(a => a.IdValue == agentConnId.IdValue))).Returns(repo.Object);

        var sut = new AgentJobsDispatcherService(clusterConfig, factory.Object, new Mock<IJobMasterLogger>().Object);

        // 51 is just "bigger than any typical batch size" -- proves BulkPushSavePendingJobAsync
        // never partitions internally, regardless of what MaxBatchSize a repository type is
        // configured with (partitioning is the caller's responsibility, e.g. JobMasterSchedulerClusterAware).
        var jobs = Enumerable.Range(0, 51)
            .Select(_ => new JobRecord(clusterId)
            {
                Id = JobMasterRandomUtil.NewGuid4(),
                JobDefinitionId = "def",
                NextPlanExecutionAt = DateTime.UtcNow,
                ScheduledAt = DateTime.UtcNow,
                Priority = JobRecordPriority.High,
                Status = JobRecordStatus.OnMaster,
                Timeout = TimeSpan.FromSeconds(1),
                MaxNumberOfRetries = 0,
                AgentConnectionId = agentConnId.IdValue,
                BucketId = bucketId,
                AgentWorkerId = "worker1",
                HostId = new JobMaster.Sdk.Models.HostIdRecord(clusterId, "testhost").IdValue,
                HostDisplayName = "testhost",
            })
            .ToList();

        await sut.BulkPushSavePendingJobAsync(agentConnId, bucketId, jobs);

        // Partitioning now happens in the caller -- the service pushes whatever it's given in one call.
        repo.Verify(x => x.BulkPushSavePendingJobAsync(bucketId, It.Is<IList<JobRecord>>(l => l.Count == jobs.Count)), Times.Once);
        factory.Verify(x => x.GetRepository(It.Is<AgentConnectionIdRecord>(a => a.IdValue == agentConnId.IdValue)), Times.Once);
    }

    private static string NewClusterId() => $"c{JobMasterRandomUtil.NewGuid4():N}";

    private static JobMasterClusterConnectionConfig CreateClusterConfig(string clusterId)
        => JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);
}
