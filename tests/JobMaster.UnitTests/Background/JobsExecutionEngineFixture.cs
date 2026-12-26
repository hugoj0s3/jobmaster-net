using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Models;
using System.Text.Json;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk.Cancellation;
using JobMaster.Engine.Background.Runners.JobsExecution;
using JobMaster.Engine.Utils;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Background;

internal sealed record EngineFixture(
    JobsExecutionEngine Engine,
    Mock<IWorkerClusterOperations> Ops,
    Mock<IMasterJobsService> Jobs,
    Mock<IMasterRecurringSchedulesService> Schedules,
    Mock<IMasterBucketsService> Buckets,
    Mock<IMasterClusterConfigurationService> ClusterCfg,
    FakeJobMasterHandler MasterHandler,
    string BucketId,
    string ClusterId,
    int BufferSize,
    IList<JobRecord> BulkUpdateWatcher,
    IList<JobRecord> SingleUpdateWatcher,
    Mock<IJobMasterBackgroundAgentWorker> Worker,
    Mock<IServiceProvider> ScopeServices,
    List<SignalRecord> AbortSignals,
    List<string> AckedAbortSignals);

internal static class JobsExecutionEngineFixture
{
    public static EngineFixture Create(
        JobPriority priority = JobPriority.High,
        int bufferSize = 10)
    {
        var clusterId = $"c{JobMasterRandomUtil.NewGuid4():N}";
        var bucketId = $"b{JobMasterRandomUtil.NewGuid4():N}";
        var clusterConfig = JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);

        var ops = new Mock<IWorkerClusterOperations>(MockBehavior.Loose);
        var jobs = new Mock<IMasterJobsService>(MockBehavior.Loose);
        var schedules = new Mock<IMasterRecurringSchedulesService>(MockBehavior.Loose);
        var buckets = new Mock<IMasterBucketsService>(MockBehavior.Loose);
        // The engine's bucket is Active unless a test says otherwise (a later Setup on Get overrides this one).
        buckets.Setup(x => x.Get(bucketId)).Returns(ActiveBucket(clusterId, bucketId));
        var logger = new Mock<IJobMasterLogger>(MockBehavior.Loose);
        var locker = new Mock<IMasterDistributedLockerService>(MockBehavior.Loose);
        var clusterCfg = new Mock<IMasterClusterConfigurationService>(MockBehavior.Loose);

        // Abort signals: what GetAsync returns (add to it to send one); an ack removes them, like the real service.
        var abortSignals = new List<SignalRecord>();
        var ackedAbortSignals = new List<string>();
        var signals = new Mock<IMasterSignalService>(MockBehavior.Loose);
        signals.Setup(x => x.GetAsync(SignalType.JobAbort, It.IsAny<string[]>()))
            .ReturnsAsync(() => { lock (abortSignals) { return abortSignals.ToList(); } });
        signals.Setup(x => x.AckAsync(SignalType.JobAbort, It.IsAny<IList<string>>()))
            .Callback<SignalType, IList<string>>((_, ids) =>
            {
                lock (abortSignals)
                {
                    ackedAbortSignals.AddRange(ids);
                    abortSignals.RemoveAll(x => ids.Contains(x.ResourceId));
                }
            })
            .Returns(Task.CompletedTask);

        // ── service provider chain for ExecuteJobAsync ────────────────────────
        var handler = new FakeJobMasterHandler();
        var innerSp = new Mock<IServiceProvider>();
        var serviceScope = new Mock<IServiceScope>();
        var scopeFactory = new Mock<IServiceScopeFactory>();
        var serviceProvider = new Mock<IServiceProvider>();

        innerSp.Setup(x => x.GetService(typeof(FakeJobMasterHandler))).Returns(handler);
        serviceScope.SetupGet(x => x.ServiceProvider).Returns(innerSp.Object);
        scopeFactory.Setup(x => x.CreateScope()).Returns(serviceScope.Object);
        serviceProvider.Setup(x => x.GetService(typeof(IServiceScopeFactory))).Returns(scopeFactory.Object);

        var worker = new Mock<IJobMasterBackgroundAgentWorker>(MockBehavior.Loose);
        worker.SetupGet(x => x.ClusterConnConfig).Returns(clusterConfig);
        worker.SetupGet(x => x.BucketBufferSize).Returns(bufferSize);
        worker.SetupGet(x => x.ParallelismFactor).Returns(1.0);
        worker.SetupGet(x => x.WorkerClusterOperations).Returns(ops.Object);
        // The engine creates its jobs' stop controls through the runtime's factory.
        var runtime = new FakeRuntime();
        worker.SetupGet(x => x.Runtime).Returns(runtime);
        worker.SetupGet(x => x.StopControl).Returns(StopControl.CreateLinked(runtime.StopControl));
        worker.SetupGet(x => x.MainServiceProvider).Returns(serviceProvider.Object);
        worker.Setup(x => x.GetClusterAwareService<IMasterJobsService>()).Returns(jobs.Object);
        worker.Setup(x => x.GetClusterAwareService<IMasterRecurringSchedulesService>()).Returns(schedules.Object);
        worker.Setup(x => x.GetClusterAwareService<IMasterBucketsService>()).Returns(buckets.Object);
        worker.Setup(x => x.GetClusterAwareService<IJobMasterLogger>()).Returns(logger.Object);
        worker.Setup(x => x.GetClusterAwareService<IMasterDistributedLockerService>()).Returns(locker.Object);
        worker.Setup(x => x.GetClusterAwareService<IMasterClusterConfigurationService>()).Returns(clusterCfg.Object);
        worker.Setup(x => x.GetClusterAwareService<IMasterSignalService>()).Returns(signals.Object);
        worker.Setup(x => x.GetClusterAwareComponent<IClusterStorageExceptionClassifier>())
            .Returns(new ClusterStorageExceptionClassifier(clusterConfig, Array.Empty<IStorageExceptionClassifier>()));

        // ── watchers ──────────────────────────────────────────────────────────
        var bulkUpdateWatcher = new List<JobRecord>();
        var singleUpdateWatcher = new List<JobRecord>();

        jobs.Setup(x => x.QueryAsync(It.IsAny<JobQueryCriteria>()))
            .ReturnsAsync(new List<JobRecord>());

        jobs.Setup(x => x.BulkUpdateAsync(It.IsAny<IList<JobRecord>>(), It.IsAny<OperationThrottler>()))
            .Callback<IList<JobRecord>, OperationThrottler>((list, _) =>
            {
                foreach (var job in list)
                    bulkUpdateWatcher.Add(Clone(job));
            })
            .ReturnsAsync((IList<JobRecord> list, OperationThrottler _) => list.ToList());

        ops.Setup(x => x.UpdateAsync(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler>()))
            .Callback<JobRecord, JobExecutionRecord?, OperationThrottler>((job, _, __) => singleUpdateWatcher.Add(Clone(job)));

        ops.Setup(x => x.Update(It.IsAny<JobRecord>(), It.IsAny<JobExecutionRecord?>(), It.IsAny<OperationThrottler>()))
            .Callback<JobRecord, JobExecutionRecord?, OperationThrottler>((job, _, __) => singleUpdateWatcher.Add(Clone(job)));

        ops.Setup(x => x.ExecWithRetryAsync(
                It.IsAny<Action<IWorkerClusterOperations>>(),
                It.IsAny<int>(),
                It.IsAny<int>()))
            .Callback<Action<IWorkerClusterOperations>, int, int>((action, _, __) => action(ops.Object))
            .Returns(Task.CompletedTask);

        ops.Setup(x => x.ExecWithRetryAsync(
                It.IsAny<Func<IWorkerClusterOperations, Task>>(),
                It.IsAny<int>(),
                It.IsAny<int>()))
            .Returns<Func<IWorkerClusterOperations, Task>, int, int>(
                (func, _, __) => func(ops.Object));

        ops.Setup(x => x.BulkUpdateAsync(It.IsAny<IList<JobRecord>>()))
            .Returns<IList<JobRecord>>(list => jobs.Object.BulkUpdateAsync(list));

        ops.Setup(x => x.BulkUpdateAsync(It.IsAny<BulkJobUpdateRequest>()))
            .Returns(Task.CompletedTask);

        ops.Setup(x => x.ExecWithRetryAsync(
                It.IsAny<Func<IWorkerClusterOperations, Task<IList<JobRecord>>>>(),
                It.IsAny<int>(),
                It.IsAny<int>()))
            .Returns<Func<IWorkerClusterOperations, Task<IList<JobRecord>>>, int, int>(
                (func, _, __) => func(ops.Object));

        var engine = new JobsExecutionEngine(worker.Object, StopControl.CreateLinked(worker.Object.StopControl), bucketId, priority);
        return new EngineFixture(
            engine,
            ops,
            jobs,
            schedules,
            buckets,
            clusterCfg,
            handler,
            bucketId,
            clusterId,
            bufferSize,
            bulkUpdateWatcher,
            singleUpdateWatcher,
            worker,
            innerSp,
            abortSignals,
            ackedAbortSignals);
    }

    /// <summary>
    /// Returns a <see cref="ClusterConfigurationModel"/> set to Active for the given cluster.
    /// Assign to <c>f.ClusterCfg.Setup(x => x.Get()).Returns(...)</c> to enable
    /// real job execution in simulation tests.
    /// </summary>
    public static ClusterConfigurationRecord ActiveClusterConfig(string clusterId)
        => ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel(clusterId) { ClusterMode = ClusterMode.Active });

    /// <summary>
    /// Creates an InBucket job with a past NextPlanExecutionAt so it passes the onboarding
    /// window check, and a far-future ProcessDeadline so it is not deadline-exceeded on arrival.
    /// </summary>
    public static JobRecord CreateInBucketJob(
        DateTime? nextPlanExecutionAt = null,
        string jobDefinitionId = FakeJobMasterHandler.DefinitionId)
    {
        return new JobRecord
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = JobRecordStatus.InBucket,
            JobDefinitionId = jobDefinitionId,
            NextPlanExecutionAt = nextPlanExecutionAt ?? DateTime.UtcNow.AddMinutes(-1),
            ProcessDeadline = DateTime.UtcNow.AddMinutes(10),
            Timeout = TimeSpan.FromMinutes(5),
        };
    }

    /// <summary>
    /// Creates multiple InBucket jobs. Defaults to 50 — enough to cross the default
    /// repository-type MaxBatchSize (50, see <c>OperationThrottlerSettingsTemplateFactory</c>)
    /// partition boundary.
    /// </summary>
    public static IList<JobRecord> CreateInBucketJobMany(
        DateTime? nextPlanExecutionAt = null,
        int count = 50,
        string jobDefinitionId = FakeJobMasterHandler.DefinitionId)
    {
        return new object[count].Select(_ => CreateInBucketJob(nextPlanExecutionAt, jobDefinitionId)).ToList();
    }

    /// <summary>
    /// Creates an InBucket job tied to a recurring schedule.
    /// </summary>
    public static JobRecord CreateRecurringJob(
        Guid sourceId,
        JobTriggerSourceType triggerType = JobTriggerSourceType.StaticRecurring)
    {
        return new JobRecord
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = JobRecordStatus.InBucket,
            JobDefinitionId = FakeJobMasterHandler.DefinitionId,
            SourceId = sourceId,
            TriggerSourceType = triggerType.ToRecord(),
            NextPlanExecutionAt = DateTime.UtcNow.AddMinutes(-1),
            ProcessDeadline = DateTime.UtcNow.AddMinutes(10),
            Timeout = TimeSpan.FromMinutes(5),
        };
    }

    /// <summary>
    /// Creates an InBucket job whose <see cref="JobRecord.ProcessDeadline"/> is already in the
    /// past so it will be returned by a deadline query and picked up by
    /// <c>CheckDeadlineJobsAsync</c>.
    /// </summary>
    public static JobRecord CreateDeadlineExceededJob()
    {
        return new JobRecord
        {
            Id = JobMasterRandomUtil.NewGuid4(),
            Status = JobRecordStatus.InBucket,
            JobDefinitionId = FakeJobMasterHandler.DefinitionId,
            NextPlanExecutionAt = DateTime.UtcNow.AddMinutes(-5),
            ProcessDeadline = DateTime.UtcNow.AddMinutes(-1),
            Timeout = TimeSpan.FromMinutes(5),
        };
    }

    public static BucketRecord ActiveBucket(string clusterId, string bucketId)
        => new() { ClusterId = clusterId, Id = bucketId, Status = BucketRecordStatus.Active };

    public static BucketRecord CompletingBucket(string clusterId, string bucketId)
        => new() { ClusterId = clusterId, Id = bucketId, Status = BucketRecordStatus.Completing };

    /// <summary>
    /// Returns a deep clone of <paramref name="job"/> by round-tripping through JSON,
    /// capturing the exact field values at the moment of the call.
    /// </summary>
    private static JobRecord Clone(JobRecord job)
        => JsonSerializer.Deserialize<JobRecord>(JsonSerializer.Serialize(job))!;
}
