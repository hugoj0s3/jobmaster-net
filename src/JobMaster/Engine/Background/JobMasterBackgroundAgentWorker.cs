using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Services;
using System.Collections.ObjectModel;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Ioc.Definitions;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.Cancellation;
using JobMaster.Engine.Background.Runners;
using JobMaster.Engine.Background.Runners.BucketLifeCycleControl;
using JobMaster.Engine.Background.Runners.CleanUpData;
using JobMaster.Engine.Background.Runners.DrainRunners;
using JobMaster.Engine.Background.Runners.JobAndRecurringScheduleLifeCycleControl;
using JobMaster.Engine.Background.Runners.JobsExecution;
using JobMaster.Engine.Background.Runners.Migration;
using JobMaster.Engine.Background.Runners.SavePendingJobs;
using JobMaster.Engine.Background.Runners.SavePendingRecurringSchedule;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Background;

internal class JobMasterBackgroundAgentWorker : IDisposable, IJobMasterBackgroundAgentWorker
{
    private AgentWorkerSnapshot agentWorkerSnapshot = null!;

    public string AgentWorkerId => agentWorkerSnapshot.Id;
    public HostId HostId => agentWorkerSnapshot.HostId;

    public string? WorkerLane => agentWorkerSnapshot.WorkerLane;

    public bool SkipWarmUpTime { get; private set; }

    public IReadOnlyDictionary<JobPriority, int> BucketQty { get; private set; } = null!;

    public JobMasterClusterConnectionConfig ClusterConnConfig { get; private set; } = null!;

    public IJobMasterRuntime? Runtime => JobMasterRuntimeSingleton.Instance;

    public bool GracefulStopRequested { get; internal set; }

    public int TransferBatchSize { get; private set; } = 0;

    public int BucketBufferSize { get; private set; }
    public TimeSpan BucketBufferLeadTime { get; private set; }

    public AgentWorkerMode Mode => agentWorkerSnapshot.Mode;

    public StopControl StopControl { get; private set; } = StopControl.None;

    public IBucketRunnersFactory BucketRunnersFactory { get; private set; } = null!;

    public IServiceProvider MainServiceProvider { get; private set; } = null!;

    public RunnerRegistry Runners { get; } = new RunnerRegistry();
    public bool IsOnWarmUpTime()
    {
        return SkipWarmUpTime == false && Runtime?.IsOnWarmUpTime() == true;
    }

    public IWorkerClusterOperations WorkerClusterOperations { get; private set; } = null!;

    public SemaphoreSlim BucketAwareSemaphoreSlim { get; private set; } = null!;
    public SemaphoreSlim MainSemaphoreSlim { get; private set; }  = new SemaphoreSlim(3);

    public bool StopImmediatelyRequested { get; internal set; } = false;

    public bool IsInitialized { get; private set; } = false;

    public DateTime? GracefulStopRequestedAt { get; private set; }
    public TimeSpan? GracefulStopPeriod { get; private set; }

    public double ParallelismFactor => agentWorkerSnapshot.ParallelismFactor;

    private readonly object mutex = new object();
    private JobMasterLockKeys lockKeys = null!;

    private List<BucketModel> BucketsCreatedOnRuntime = new List<BucketModel>();

    // Services
    private IMasterBucketsService masterBucketsService = null!;

    private IJobMasterLogger logger = null!;

    private IJobsExecutionEngineFactory jobsExecutionEngineFactory = null!;

    internal JobMasterBackgroundAgentWorker()
    {
    }

    internal IJobMasterClusterAwareComponentFactory JobMasterClusterAwareAwareFactory => JobMasterClusterAwareComponentFactories.GetFactory(this.ClusterConnConfig.ClusterId);

    private void InitializeDependencies()
    {
        masterBucketsService = this.GetClusterAwareService<IMasterBucketsService>();
        BucketRunnersFactory = this.GetClusterAwareComponent<IBucketRunnersFactory>();
        WorkerClusterOperations = this.GetClusterAwareComponent<IWorkerClusterOperations>();

        logger = this.GetClusterAwareService<IJobMasterLogger>();

        jobsExecutionEngineFactory = new JobsExecutionEngineFactory();
    }

    private ClusterMode? ResolveClusterMode()
        => this.GetClusterAwareService<IMasterClusterConfigurationService>().Get()?.ClusterMode.ToPublic();

    // Active is the only cluster mode where worker mode drives what loads.
    private async Task LoadActiveRunnersAsync()
    {
        if (Mode == AgentWorkerMode.Coordinator)
        {
            await StartCoordinatorAsync();
        }
        else
        {
            // ValidateClusterDefinitions guarantees every non-Coordinator worker on an Active cluster resolves to
            // a registered agent connection, so agentWorkerSnapshot.AgentConnectionId is never null here.
            await StartNonCoordinatorAsync(agentWorkerSnapshot.AgentConnectionId!);
        }
    }

    private async Task StartCommonHeartbeatRunnersAsync()
    {
        logger.Info("Starting JobMasterBackgroundAgentWorker", JobMasterLogCategory.AgentWorker, this.AgentWorkerId);
        var heartBeatRunner = new KeepAliveWorkerRunner(this);
        await heartBeatRunner.StartAsync();

        var hostHeartBeatRunner = new KeepAliveHostRunner(this);
        await hostHeartBeatRunner.StartAsync();
    }

    private void MarkInitialized()
    {
        // Mark as initialized after all buckets and runners are created
        IsInitialized = true;
        logger.Info("Started JobMasterBackgroundAgentWorker - Initialization complete", JobMasterLogCategory.AgentWorker, this.AgentWorkerId);
    }

    private async Task StartCoordinatorAsync()
    {
        await StartCommonHeartbeatRunnersAsync();
        await LoadCoordinatorRunnersAsync();

        MarkInitialized();
    }

    // Archive clusters never dispatch or schedule jobs, so the bucket-assignment/scheduling coordinator
    // runners would be permanent no-ops here — only heartbeat, the deletion/cleanup runners and the
    // migrate runners apply. The migrate runners move jobs/schedules that landed after the switch to
    // Archived (the scheduler's mode check isn't atomic with its write) to the stored TargetActiveClusterId.
    // Jobs still in buckets of dead workers get there too: their buckets are marked Lost and the deadline
    // runner returns them to OnMaster. Lost buckets aren't drained (no Drain/Full worker on Archived).
    // Reached for both Coordinator and Full workers on an Archived cluster (Full behaves exactly
    // like Coordinator there — see ValidateClusterDefinitions' ActsAsCoordinator check — so there's no agent
    // connection to load and nothing to drain either way).
    private async Task LoadArchivedRunnersAsync()
    {
        await StartCommonHeartbeatRunnersAsync();

        var deleteExpiredGenericRecordsRunner = new DeleteExpiredGenericRecordsRunner(this);
        await deleteExpiredGenericRecordsRunner.StartAsync();

        var deleteOldFinalJobsRunner = new DeleteOldFinalJobsRunner(this);
        await deleteOldFinalJobsRunner.StartAsync();

        var deleteOldInactiveRecurringSchedulesRunner = new DeleteOldInactiveRecurringSchedulesRunner(this);
        await deleteOldInactiveRecurringSchedulesRunner.StartAsync();

        var deleteOldLogsRunner = new DeleteOldLogsRunner(this);
        await deleteOldLogsRunner.StartAsync();

        var markBucketAsLostRunner = new MarkBucketAsLostRunner(this);
        await markBucketAsLostRunner.StartAsync();

        var processDeadlineTimeoutRunner = new HeldOnMasterDeadlineTimeoutJobsRunner(this);
        await processDeadlineTimeoutRunner.StartAsync();

        var migrateJobsRunner = new MigrateJobsRunner(this);
        await migrateJobsRunner.StartAsync();

        var migrateRecurringSchedulesRunner = new MigrateRecurringSchedulesRunner(this);
        await migrateRecurringSchedulesRunner.StartAsync();

        MarkInitialized();
    }

    // Migrating clusters may still have real buckets/workers left over from before the mode flip
    // (the online-migration scenario), so the full coordinator runner set is reused as-is —
    // AssignJobsToBucketsRunner/ScheduleRecurringJobsRunner are already self-gated to ClusterMode.Active
    // internally, so they no-op here rather than needing to be excluded. Coordinator-mode workers have
    // no agent connection (enforced by ValidateClusterDefinitions) and stop after that; Drain/Full workers continue
    // on to drain out any pre-existing buckets, at a pace matching how busy that mode already is
    // elsewhere (fast for Drain, slower for Full, same intervals used on an Active cluster).
    private async Task LoadMigrateRunnersAsync()
    {
        await StartCommonHeartbeatRunnersAsync();

        await LoadCoordinatorRunnersAsync();

        var migrateJobsRunner = new MigrateJobsRunner(this);
        await migrateJobsRunner.StartAsync();

        var migrateRecurringSchedulesRunner = new MigrateRecurringSchedulesRunner(this);
        await migrateRecurringSchedulesRunner.StartAsync();

        if (Mode == AgentWorkerMode.Coordinator)
        {
            MarkInitialized();
            return;
        }

        var agentConnectionId = agentWorkerSnapshot.AgentConnectionId!;
        await LoadAgentConnectionRunnersAsync(agentConnectionId);

        var drainInterval = Mode == AgentWorkerMode.Full ? TimeSpan.FromMinutes(1) : TimeSpan.FromSeconds(10);
        await LoadDrainJobsRunnerAsync(agentConnectionId, drainInterval, drainInterval);

        MarkInitialized();
    }

    private async Task StartNonCoordinatorAsync(AgentConnectionId agentConnectionId)
    {
        await StartCommonHeartbeatRunnersAsync();

        // Started alongside the other heartbeat runners above, before any mode-specific
        // work, so the agent connection heartbeat doesn't lag behind for workers with a
        // lot of bucket/runner setup to do (e.g. Full/Execution with many buckets).
        await LoadAgentConnectionRunnersAsync(agentConnectionId);

        if (this.Mode == AgentWorkerMode.Full)
        {
            await LoadFullRunnersAsync(agentConnectionId);
        }

        if (this.Mode == AgentWorkerMode.Drain)
        {
            await LoadDrainJobsRunnerAsync(agentConnectionId, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(10));
            await LoadDrainMaintenanceRunnersAsync();
        }

        if (this.Mode == AgentWorkerMode.Execution)
        {
            await LoadExecutionRunners(agentConnectionId);
        }

        MarkInitialized();
    }

    private async Task LoadAgentConnectionRunnersAsync(AgentConnectionId agentConnectionId)
    {
        var agentConnectionHeartBeatRunner = new KeepAliveAgentConnectionRunner(this, agentConnectionId);
        await agentConnectionHeartBeatRunner.StartAsync();

        // Runs in Full, Execution, and Drain modes — excluded from Coordinator since it never
        // saves recurring schedules and therefore never populates the queue.
        // Consumes the in-memory queue fed by save runners (execution and drain paths) after
        // activating a schedule, triggering immediate next-job scheduling.
        // Started once here rather than inside each mode's loader to avoid duplicate instances.
        // ScheduleRecurringJobsRunner (coordinator) remains the fallback for schedules not
        // caught by this fast path.
        var recentlyInsertedScheduleRunner = new RecentlyInsertedScheduleRecurringJobsRunner(this);
        await recentlyInsertedScheduleRunner.StartAsync();
    }

    // Only ever reached on an Active cluster — Archived/Migrating are both intercepted in StartAsync
    // before worker mode is even considered.
    private async Task LoadFullRunnersAsync(AgentConnectionId agentConnectionId)
    {
        // Load buckets first to avoid deadlocks with maintenance runners
        await LoadExecutionRunners(agentConnectionId);

        // Then load coordination and drain runners after buckets are created
        await LoadCoordinatorRunnersAsync();
        await LoadDrainJobsRunnerAsync(agentConnectionId, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1));
    }


    private async Task LoadDrainJobsRunnerAsync(AgentConnectionId agentConnectionId, TimeSpan drainCoordinatorInterval, TimeSpan assignedLostInterval)
    {
        // Drain-specific pipeline coordination (no heartbeat here)
        var drainJobsRunnerCreatorRunner = new DrainRunnersCoordinator(this, agentConnectionId, drainCoordinatorInterval);
        await drainJobsRunnerCreatorRunner.StartAsync();

        var assignedLostBucketToDrainRunner = new AssignedLostBucketsRunner(this, succeedInterval: assignedLostInterval);
        await assignedLostBucketToDrainRunner.StartAsync();
    }

    private async Task LoadDrainMaintenanceRunnersAsync()
    {
        // Maintenance tasks useful during drain mode
        var markBucketAsLostRunner = new MarkBucketAsLostRunner(this, succeedInterval: TimeSpan.FromSeconds(30));
        await markBucketAsLostRunner.StartAsync();

        var destroyReadyToDeleteBucketsRunner = new DestroyReadyToDeleteBucketsRunner(this);
        await destroyReadyToDeleteBucketsRunner.StartAsync();
    }

    private async Task LoadCoordinatorRunnersAsync()
    {
        var assignHeldJobsRunner = new AssignJobsToBucketsRunner(this);
        await assignHeldJobsRunner.StartAsync();

        var processDeadlineTimeoutRunner = new HeldOnMasterDeadlineTimeoutJobsRunner(this);
        await processDeadlineTimeoutRunner.StartAsync();

        var workerStopCoordinatorRunner = new WorkerStopCoordinatorRunner(this);
        await workerStopCoordinatorRunner.StartAsync();

        var markBucketAsLostRunner = new MarkBucketAsLostRunner(this);
        await markBucketAsLostRunner.StartAsync();

        var destroyReadyToDeleteBucketsRunner = new DestroyReadyToDeleteBucketsRunner(this);
        await destroyReadyToDeleteBucketsRunner.StartAsync();

        var assignedLostBucketToDrainRunner = new AssignedLostBucketsRunner(this, succeedInterval: TimeSpan.FromMinutes(1));
        await assignedLostBucketToDrainRunner.StartAsync();

        var deadWorkerCleanupRunner = new CleanupDeadWorkerRunner(this);
        await deadWorkerCleanupRunner.StartAsync();

        var scheduleRecurringJobsRunner = new ScheduleRecurringJobsRunner(this);
        await scheduleRecurringJobsRunner.StartAsync();

        var deleteExpiredGenericRecordsRunner = new DeleteExpiredGenericRecordsRunner(this);
        await deleteExpiredGenericRecordsRunner.StartAsync();

        var deleteOldFinalJobsRunner = new DeleteOldFinalJobsRunner(this);
        await deleteOldFinalJobsRunner.StartAsync();

        var deleteOldInactiveRecurringSchedulesRunner = new DeleteOldInactiveRecurringSchedulesRunner(this);
        await deleteOldInactiveRecurringSchedulesRunner.StartAsync();

        var staticRecurringDefinitionsKeepAliveRunner = new StaticRecurringDefinitionsKeepAliveRunner(this);
        await staticRecurringDefinitionsKeepAliveRunner.StartAsync();

        var cancelJobsFromRecurScheduleInactiveOrCanceled = new CancelJobsFromRecurScheduleInactiveOrCanceledRunner(this);
        await cancelJobsFromRecurScheduleInactiveOrCanceled.StartAsync();

        var deleteOldLogsRunner = new DeleteOldLogsRunner(this);
        await deleteOldLogsRunner.StartAsync();

        var cleanupDeadAgentConnectionsRunner = new CleanupDeadAgentConnectionsRunner(this);
        await cleanupDeadAgentConnectionsRunner.StartAsync();

        var cleanupDeadHostsRunner = new CleanupDeadHostsRunner(this);
        await cleanupDeadHostsRunner.StartAsync();
    }

    private async Task LoadExecutionRunners(AgentConnectionId agentConnectionId)
    {
        var buckets = new List<BucketModel>();
        foreach (var item in this.BucketQty)
        {
            var bucketQty = item.Value;
            var bucketPriority = item.Key;
            var createdBuckets = await CreateBucketsAsync(bucketPriority, bucketQty, agentConnectionId);
            buckets.AddRange(createdBuckets);

            // Add to BucketsCreatedOnRuntime immediately so GetOrCreateEngine can validate
            foreach (var bucket in createdBuckets)
            {
                this.RegisterRuntimeBucket(bucket);
            }
        }

        foreach (var bucketModel in buckets)
        {
            var saveJobsRunner = this.BucketRunnersFactory.NewSavePendingJobsRunner(this, agentConnectionId);
            saveJobsRunner.DefineBucketId(bucketModel.Id);
            await saveJobsRunner.StartAsync();

            var jobsExecutionRunner =
                this.BucketRunnersFactory.NewJobsExecutionRunner(
                    this, agentConnectionId, bucketModel.Id, bucketModel.Priority);
            await jobsExecutionRunner.StartAsync();

            var saveRecurringScheduleRunner = this.BucketRunnersFactory.NewSaveRecurringSchedulerRunner(this, agentConnectionId);
            saveRecurringScheduleRunner.DefineBucketId(bucketModel.Id);
            await saveRecurringScheduleRunner.StartAsync();
        }
    }

    private async Task<IList<BucketModel>> CreateBucketsAsync(JobPriority priority, int qty, AgentConnectionId agentConnectionId)
    {
        var buckets = new List<BucketModel>();
        for (int i = 0; i < qty; i++)
        {
            var bucket = await this.masterBucketsService.CreateAsync(agentConnectionId, AgentWorkerId, priority);
            buckets.Add(bucket);

            await Task.Delay(JobMasterRandomUtil.GetInt(50, 100));
        }

        return buckets;
    }

    public T GetClusterAwareService<T>() where T : class, IJobMasterClusterAwareService
    {
        return JobMasterClusterAwareAwareFactory.GetService<T>();
    }

    public T GetClusterAwareRepository<T>() where T : class
    {
        return JobMasterClusterAwareAwareFactory.GetMasterRepository<T>();
    }

    public T GetClusterAwareComponent<T>() where T : class, IJobMasterClusterAwareComponent
    {
        return JobMasterClusterAwareAwareFactory.GetComponent<T>();
    }

    public static async Task<JobMasterBackgroundAgentWorker> CreateAsync(
        IServiceProvider serviceProvider,
        WorkerDefinition workerDefinition)
    {
        if (JobMasterRuntimeSingleton.Instance?.Started == true)
        {
            throw new InvalidOperationException("JobMasterRuntime is already started");
        }

        var clusterId = workerDefinition.ClusterId;
        var agentConnName = workerDefinition.AgentConnectionName;
        var workerName = workerDefinition.WorkerName;
        var workerLane = workerDefinition.WorkerLane;

        // Guaranteed by ClusterConfigBuilder.Finish (config created per cluster definition); kept as an assert.
        var clusterConfig = JobMasterClusterConnectionConfig.Get(clusterId, includeNotReady: true);
        if (clusterConfig == null)
        {
            throw new ArgumentException($"Cluster '{clusterId}' not found");
        }

        // JobMasterRuntime.ValidateClusterDefinitions already guarantees Coordinator workers have no
        // AgentConnectionName and every other mode has one that resolves to a registered
        // connection, so there's nothing left to validate here — just resolve it.
        var agentConfig = !string.IsNullOrEmpty(agentConnName) ?
            clusterConfig.GetAgentConnectionConfig(agentConnName) : null;

        var agentConnectionId = agentConfig?.Id;

        var clusterAwareFactory = JobMasterClusterAwareComponentFactories.GetFactory(clusterConfig.ClusterId);
        var masterAgentsService =
            clusterAwareFactory.GetComponent<IMasterAgentWorkersService>();

        // Environment.ProcessorCount reflects this container's own CPU allocation (cgroup-aware
        // since .NET Core 3.0), so an unset ParallelismFactor scales with what the worker actually
        // has available instead of a fixed multiplier that's too low on a beefy container and too
        // high on a constrained one. Capped so a very large container doesn't over-provision slots.
        var parallelismFactor = workerDefinition.ParallelismFactor ?? Math.Min(Environment.ProcessorCount, JobMasterDefaults.Worker.MaxParallelismFactor);
        var agentWorker = new AgentWorkerSnapshot(
            await masterAgentsService.RegisterWorkerAsync(agentConnectionId, workerName!, workerLane, workerDefinition.Mode.ToRecord(), parallelismFactor));

        var qtyOfBuckets = workerDefinition.BucketQty.Sum(x => x.Value);
        var background = new JobMasterBackgroundAgentWorker()
        {
            ClusterConnConfig = clusterConfig,
            MainServiceProvider = serviceProvider,
            BucketQty = new ReadOnlyDictionary<JobPriority, int>(workerDefinition.BucketQty),
            TransferBatchSize = workerDefinition.TransferBatchSize,
            BucketBufferSize = workerDefinition.BucketBufferSize,
            BucketBufferLeadTime = workerDefinition.BucketBufferLeadTime,
            BucketAwareSemaphoreSlim = new SemaphoreSlim(qtyOfBuckets),
            SkipWarmUpTime = workerDefinition.SkipWarmUpTime,
        };
        background.agentWorkerSnapshot = agentWorker;
        background.lockKeys = new JobMasterLockKeys(clusterConfig.ClusterId);

        background.InitializeDependencies();

        return background;
    }

    public async Task StartAsync()
    {
        // Before any runner starts: each runner links its own stop control to this one.
        var runtime = Runtime ?? throw new InvalidOperationException($"Worker {AgentWorkerId} has no runtime to get its stop control from.");
        StopControl = runtime.StopControlFactory.ForWorker(this);

        var clusterMode = ResolveClusterMode();

        if (clusterMode == ClusterMode.Migrating)
        {
            await LoadMigrateRunnersAsync();
        }
        else if (clusterMode == ClusterMode.Archived)
        {
            await LoadArchivedRunnersAsync();
        }
        else
        {
            await LoadActiveRunnersAsync();
        }
    }

    public async Task StopImmediatelyAsync()
    {
        lock (this.mutex)
        {
            if (this.StopImmediatelyRequested)
            {
                return;
            }

            this.StopImmediatelyRequested = true;
        }

        // The worker's own stop reaches every runner's loop at once (linked); each runner's stop then waits for its
        // cleanup. None: the worker never started, so it has no runners.
        if (!this.StopControl.IsNone)
        {
            await this.StopControl.StopAsync();
        }

        await Task.WhenAll(this.Runners.Snapshot().Select(StopRunnerAsync));

        await MarkOwnedBucketsAsLostAsync();
    }

    private async Task StopRunnerAsync(IJobMasterRunner runner)
    {
        try
        {
            await runner.StopAsync();
        }
        catch (Exception e)
        {
            // One runner's failed cleanup mustn't skip the others or the bucket hand-over.
            logger.Error($"Runner {runner.GetType().Name} failed to stop.", JobMasterLogCategory.AgentWorker, this.AgentWorkerId, exception: e);
        }
    }

    // The worker is going away: hand every bucket it still owns to another worker now (draining ones included, so
    // their drain restarts elsewhere) instead of waiting for the dead-worker detection.
    private async Task MarkOwnedBucketsAsLostAsync()
    {
        var buckets = await this.masterBucketsService.QueryAllNoCacheAsync();
        foreach (var bucket in SelectBucketsToHandOver(buckets, this.AgentWorkerId))
        {
            await WorkerClusterOperations.MarkBucketAsLostAsync(bucket);
        }
    }

    internal static IList<BucketModel> SelectBucketsToHandOver(IEnumerable<BucketModel> buckets, string agentWorkerId) =>
        buckets
            .Where(b => b.AgentWorkerId == agentWorkerId)
            .Where(b => b.Status is not (BucketStatus.Lost or BucketStatus.ReadyToDelete))
            .ToList();

    public void RequestGracefulStop(TimeSpan? period = null)
    {
        if (period < JobMasterConstants.MinGracefulStopPeriod)
        {
            throw new ArgumentOutOfRangeException(nameof(period), period,
                $"A graceful stop period must be at least {JobMasterConstants.MinGracefulStopPeriod}.");
        }

        this.GracefulStopRequestedAt = DateTime.UtcNow;
        this.GracefulStopPeriod = period ?? JobMasterConstants.DefaultGracefulStopPeriod;

        foreach (var bucket in this.BucketsCreatedOnRuntime)
        {
            if (bucket.Status == BucketStatus.Active)
            {
                bucket.MarkAsCompleting();
                masterBucketsService.Update(bucket);
            }
        }

        this.GracefulStopRequested = true;
    }

    public IJobsExecutionEngine? GetEngine(string bucketId)
    {
       return jobsExecutionEngineFactory.Get(bucketId);
    }

    public IJobsExecutionEngine GetOrCreateEngine(StopControl runnerStopControl, JobPriority priority, string bucketId)
    {
        var bucket = BucketsCreatedOnRuntime.FirstOrDefault(b => b.Id == bucketId);
        if (bucket is null)
        {
            throw new ArgumentException("Bucket not found");
        }

        return jobsExecutionEngineFactory.GetOrCreate(this, runnerStopControl, priority, bucketId);
    }

    public void RegisterRuntimeBucket(BucketModel bucket)
    {
        if (bucket is null)
        {
            throw new ArgumentNullException(nameof(bucket));
        }

        lock (this.mutex)
        {
            if (this.BucketsCreatedOnRuntime.Any(b => b.Id == bucket.Id))
            {
                return;
            }

            this.BucketsCreatedOnRuntime.Add(bucket);
        }
    }

    public void Dispose()
    {
        this.StopControl.Dispose();
    }
}
