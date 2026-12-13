using JobMaster.Engine.Abstractions.Background.SavePendingRecurringSchedules;
using JobMaster.Engine.Abstractions.Background.SavePendingJobs;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Models;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk.Cancellation;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.UnitTests.Background.Runners;

internal sealed record RunnerFixture(
    Mock<IJobMasterBackgroundAgentWorker> Worker,
    RunnerFakes.FakeDistributedLocker Locker,
    RunnerFakes.FakeAgentWorkersService AgentWorkers,
    RunnerFakes.FakeJobsService JobsService,
    RunnerFakes.FakeBucketsService Buckets,
    RunnerFakes.FakeClusterConfigService ClusterConfig,
    RunnerFakes.FakeJobsRepository JobsRepository,
    RunnerFakes.FakeGenericRecordRepository GenericRecords,
    RunnerFakes.FakeLogsRepository LogsRepository,
    RunnerFakes.FakeRecurringSchedulesRepository RecurringSchedules,
    RunnerFakes.FakeAgentJobsDispatcherService JobsDispatcher,
    RunnerFakes.FakeHeartbeatService HeartbeatService,
    RunnerFakes.FakeHostService HostService,
    RunnerFakes.FakeAgentConnectionService AgentConnectionService,
    RunnerFakes.FakeMasterRecurringSchedulesService RecurringSchedulesService,
    RunnerFakes.FakeRecurringSchedulePlanner RecurringSchedulePlanner,
    RunnerFakes.FakeRecentlyInsertedRecurringScheduleQueue RecentlyInsertedQueue,
    Mock<IWorkerClusterOperations> WorkerClusterOps,
    Mock<IJobMasterLogger> Logger,
    string WorkerId,
    string ClusterId,
    AgentConnectionIdRecord AgentConnectionId)
{
    public static RunnerFixture Create()
    {
        var clusterId = $"c{JobMasterRandomUtil.NewGuid4():N}";
        var workerId = $"w{JobMasterRandomUtil.NewGuid4():N}";
        var agentConnectionId = new AgentConnectionIdRecord(clusterId, "fake-agent");
        var hostId = new HostIdRecord(clusterId, "fake-host");
        var clusterConnConfig = JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);
        clusterConnConfig.AddAgentConnectionString("fake-agent", "conn", "repo");
        clusterConnConfig.MarkAsReady();

        // â”€â”€ fakes â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        var locker = new RunnerFakes.FakeDistributedLocker();
        var agentWorkers = new RunnerFakes.FakeAgentWorkersService();
        var jobsService = new RunnerFakes.FakeJobsService();
        var buckets = new RunnerFakes.FakeBucketsService();
        var clusterConfig = new RunnerFakes.FakeClusterConfigService();
        var jobsRepository = new RunnerFakes.FakeJobsRepository();
        var genericRecords = new RunnerFakes.FakeGenericRecordRepository();
        var logsRepository = new RunnerFakes.FakeLogsRepository();
        var recurringSchedules = new RunnerFakes.FakeRecurringSchedulesRepository();
        var jobsDispatcher = new RunnerFakes.FakeAgentJobsDispatcherService();
        var heartbeatService = new RunnerFakes.FakeHeartbeatService();
        var hostService = new RunnerFakes.FakeHostService();
        var agentConnectionService = new RunnerFakes.FakeAgentConnectionService();
        var recurringSchedulesService = new RunnerFakes.FakeMasterRecurringSchedulesService();
        var recurringSchedulePlanner = new RunnerFakes.FakeRecurringSchedulePlanner();
        var recentlyInsertedQueue = new RunnerFakes.FakeRecentlyInsertedRecurringScheduleQueue();

        // â”€â”€ mocks â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        var workerClusterOps = new Mock<IWorkerClusterOperations>(MockBehavior.Loose);
        var logger = new Mock<IJobMasterLogger>(MockBehavior.Loose);

        workerClusterOps
            .Setup(x => x.CountActiveCoordinatorWorkersAsync())
            .ReturnsAsync(1);

        workerClusterOps
            .Setup(x => x.ExecWithRetryAsync(
                It.IsAny<Action<IWorkerClusterOperations>>(),
                It.IsAny<int>(),
                It.IsAny<int>()))
            .Callback<Action<IWorkerClusterOperations>, int, int>((action, _, _) => action(workerClusterOps.Object))
            .Returns(Task.CompletedTask);

        workerClusterOps
            .Setup(x => x.ExecWithRetryAsync(
                It.IsAny<Func<IWorkerClusterOperations, Task>>(),
                It.IsAny<int>(),
                It.IsAny<int>()))
            .Returns<Func<IWorkerClusterOperations, Task>, int, int>(
                (func, _, _) => func(workerClusterOps.Object));

        // â”€â”€ background worker â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        var worker = new Mock<IJobMasterBackgroundAgentWorker>(MockBehavior.Loose);
        worker.SetupGet(x => x.ClusterConnConfig).Returns(clusterConnConfig);
        worker.SetupGet(x => x.AgentWorkerId).Returns(workerId);
        worker.SetupGet(x => x.ClusterId).Returns(clusterId);
        worker.SetupGet(x => x.AgentConnectionId).Returns(agentConnectionId.IdValue);
        worker.SetupGet(x => x.HostId).Returns(hostId.IdValue);
        worker.SetupGet(x => x.TransferBatchSize).Returns(50);
        worker.SetupGet(x => x.BucketBufferSize).Returns(10);
        worker.SetupGet(x => x.GracefulStopRequested).Returns(false);
        worker.SetupGet(x => x.StopImmediatelyRequested).Returns(false);
        worker.SetupGet(x => x.GracefulStopRequestedAt).Returns((DateTime?)null);
        worker.SetupGet(x => x.GracefulStopPeriod).Returns((TimeSpan?)null);
        // A runner gets its stop control from the runtime's factory, linked to its worker's, when it starts.
        var runtime = new FakeRuntime();
        worker.SetupGet(x => x.Runtime).Returns(runtime);
        worker.SetupGet(x => x.StopControl).Returns(StopControl.CreateLinked(runtime.StopControl));
        worker.SetupGet(x => x.BucketAwareSemaphoreSlim).Returns(new SemaphoreSlim(1, 1));
        worker.SetupGet(x => x.MainSemaphoreSlim).Returns(new SemaphoreSlim(1, 1));
        // Runners started through the worker really run, each in its life cycle, like on a real worker.
        var runnerLifeCycles = new RunnerLifeCycleCollection();
        worker.SetupGet(x => x.RunnerLifeCycles).Returns(runnerLifeCycles);
        worker.SetupGet(x => x.Runners).Returns(() => runnerLifeCycles.Runners());
        worker.Setup(x => x.StartRunnerAsync(It.IsAny<IJobMasterRunner>()))
            .Returns<IJobMasterRunner>(r => new RunnerLifeCycle(worker.Object, r).StartAsync());
        worker.Setup(x => x.StopRunnerAsync(It.IsAny<IJobMasterRunner>()))
            .Returns<IJobMasterRunner>(r => runnerLifeCycles.Find(r)?.StopAsync() ?? Task.CompletedTask);
        worker.SetupGet(x => x.WorkerClusterOperations).Returns(workerClusterOps.Object);
        worker.SetupGet(x => x.IsInitialized).Returns(true);

        // services
        worker.Setup(x => x.GetClusterAwareService<IMasterDistributedLockerService>()).Returns(locker);
        worker.Setup(x => x.GetClusterAwareService<IMasterAgentWorkersService>()).Returns(agentWorkers);
        worker.Setup(x => x.GetClusterAwareService<IMasterJobsService>()).Returns(jobsService);
        worker.Setup(x => x.GetClusterAwareService<IMasterBucketsService>()).Returns(buckets);
        worker.Setup(x => x.GetClusterAwareService<IMasterClusterConfigurationService>()).Returns(clusterConfig);
        worker.Setup(x => x.GetClusterAwareService<IAgentJobsDispatcherService>()).Returns(jobsDispatcher);
        worker.Setup(x => x.GetClusterAwareService<IWorkerClusterOperations>()).Returns(workerClusterOps.Object);
        worker.Setup(x => x.GetClusterAwareService<IJobMasterLogger>()).Returns(logger.Object);
        worker.SetupGet(x => x.Logger).Returns(logger.Object);
        // Runners get their save operations from the worker: the real ones, over the mocked services.
        worker.Setup(x => x.CreateJobSavePendingOperation(It.IsAny<string>()))
            .Returns<string>(bucketId => new JobSavePendingOperation(worker.Object, bucketId));
        worker.Setup(x => x.CreateRecurringScheduleSavePendingOperation())
            .Returns(() => new RecurringScheduleSavePendingOperation(worker.Object));
        worker.Setup(x => x.GetClusterAwareService<IMasterHeartbeatService>()).Returns(heartbeatService);
        worker.Setup(x => x.GetClusterAwareService<IMasterHostService>()).Returns(hostService);
        worker.Setup(x => x.GetClusterAwareService<IMasterAgentConnectionService>()).Returns(agentConnectionService);
        worker.Setup(x => x.GetClusterAwareService<IMasterRecurringSchedulesService>()).Returns(recurringSchedulesService);
        worker.Setup(x => x.GetClusterAwareService<IRecurringSchedulePlanner>()).Returns(recurringSchedulePlanner);
        worker.Setup(x => x.GetClusterAwareService<IRecentlyInsertedRecurringScheduleQueue>()).Returns(recentlyInsertedQueue);

        // repositories
        worker.Setup(x => x.GetClusterAwareRepository<IMasterJobsRepository>()).Returns(jobsRepository);
        worker.Setup(x => x.GetClusterAwareRepository<IMasterGenericRecordRepository>()).Returns(genericRecords);
        worker.Setup(x => x.GetClusterAwareRepository<IMasterLogsRepository>()).Returns(logsRepository);
        worker.Setup(x => x.GetClusterAwareRepository<IMasterRecurringSchedulesRepository>()).Returns(recurringSchedules);

        return new RunnerFixture(
            worker,
            locker,
            agentWorkers,
            jobsService,
            buckets,
            clusterConfig,
            jobsRepository,
            genericRecords,
            logsRepository,
            recurringSchedules,
            jobsDispatcher,
            heartbeatService,
            hostService,
            agentConnectionService,
            recurringSchedulesService,
            recurringSchedulePlanner,
            recentlyInsertedQueue,
            workerClusterOps,
            logger,
            workerId,
            clusterId,
            agentConnectionId);
    }

    // â”€â”€ bucket helpers â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    /// <summary>The bucket a bucket runner is given; its stored state comes from <see cref="Buckets"/>.</summary>
    public BucketRecord Bucket(string bucketId) => ActiveBucket(ClusterId, bucketId, WorkerId);

    public static BucketRecord ActiveBucket(string clusterId, string bucketId, string workerId = "fake-worker")
        => new()
        { ClusterId = clusterId,
            Id = bucketId,
            Status = BucketRecordStatus.Active,
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "fake-agent").IdValue,
            AgentWorkerId = workerId,
            LastStatusChangeAt = DateTime.UtcNow.AddSeconds(-30),
        };

    public static BucketRecord CompletingBucket(string clusterId, string bucketId, string workerId = "fake-worker")
        => new()
        { ClusterId = clusterId,
            Id = bucketId,
            Status = BucketRecordStatus.Completing,
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "fake-agent").IdValue,
            AgentWorkerId = workerId,
            LastStatusChangeAt = DateTime.UtcNow.AddSeconds(-30),
        };

    public static BucketRecord LostBucket(string clusterId, string bucketId, string workerId = "fake-worker")
        => new()
        { ClusterId = clusterId,
            Id = bucketId,
            Status = BucketRecordStatus.Lost,
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "fake-agent").IdValue,
            AgentWorkerId = workerId,
            LastStatusChangeAt = DateTime.UtcNow.AddSeconds(-30),
        };

    public static BucketRecord DrainingBucket(string clusterId, string bucketId, string workerId = "fake-worker")
        => new()
        { ClusterId = clusterId,
            Id = bucketId,
            Status = BucketRecordStatus.Draining,
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "fake-agent").IdValue,
            AgentWorkerId = workerId,
            LastStatusChangeAt = DateTime.UtcNow.AddSeconds(-30),
        };

    public static BucketRecord ReadyToDeleteBucket(string clusterId, string bucketId, string workerId = "fake-worker")
        => new()
        { ClusterId = clusterId,
            Id = bucketId,
            Status = BucketRecordStatus.ReadyToDelete,
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "fake-agent").IdValue,
            AgentWorkerId = workerId,
            LastStatusChangeAt = DateTime.UtcNow.AddSeconds(-30),
        };

    // â”€â”€ job helpers â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    public static JobRecord FinalizedJob(DateTime finalizedAt, JobStatus status = JobStatus.Succeeded)
        => new()
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = status.ToRecord(),
            FinalizedAt = finalizedAt,
        };

    // â”€â”€ connection helpers â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    public static AgentConnectionRecord AliveAgentConnection(string clusterId, string name = "fake-agent")
        => new()
        {
            ClusterId = clusterId,
            Id = new AgentConnectionIdRecord(clusterId, name).IdValue,
            LastHeartbeatAt = DateTime.UtcNow,
            FingerprintCreatedAt = DateTime.UtcNow,
        };

    public static AgentConnectionRecord DeadAgentConnection(
        string clusterId,
        string name = "dead-agent",
        bool protectChanges = false)
        => new()
        {
            ClusterId = clusterId,
            Id = new AgentConnectionIdRecord(clusterId, name).IdValue,
            LastHeartbeatAt = DateTime.UtcNow.AddMinutes(-10),
            FingerprintCreatedAt = DateTime.UtcNow.AddHours(-1),
            ProtectConnectionChanges = protectChanges,
        };

    // â”€â”€ host helpers â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    public static HostRecord AliveHost(string clusterId, string hostName = "fake-host")
    {
        var hostId = new HostIdRecord(clusterId, hostName);
        return new HostRecord
        {
            ClusterId = clusterId,
            Id = hostId.IdValue,
            HostDisplayName = hostId.HostDisplayName,
            LastHeartbeat = DateTime.UtcNow,
        };
    }

    public static HostRecord DeadHost(string clusterId, string hostName = "dead-host")
    {
        var hostId = new HostIdRecord(clusterId, hostName);
        return new HostRecord
        {
            ClusterId = clusterId,
            Id = hostId.IdValue,
            HostDisplayName = hostId.HostDisplayName,
            LastHeartbeat = DateTime.UtcNow.AddMinutes(-10),
        };
    }

    // â”€â”€ recurring schedule helpers â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    public static RecurringScheduleRecord ActiveSchedule(string clusterId)
        => new(clusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = RecurringScheduleRecordStatus.Active,
        };

    public static RecurringScheduleRecord InactiveSchedule(string clusterId)
        => new(clusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = RecurringScheduleRecordStatus.Inactive,
        };

    public static RecurringScheduleRecord CanceledScheduleWithJobCancellationPending(string clusterId)
        => new(clusterId)
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = RecurringScheduleRecordStatus.Canceled,
            IsJobCancellationPending = true,
        };
}
