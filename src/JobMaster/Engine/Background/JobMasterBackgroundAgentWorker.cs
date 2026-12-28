using JobMaster.Engine.Abstractions.Background.SavePendingRecurringSchedules;
using JobMaster.Engine.Abstractions.Background.SavePendingJobs;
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
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk.Cancellation;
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
using JobMaster.Sdk.Runners;

namespace JobMaster.Engine.Background;

internal class JobMasterBackgroundAgentWorker : IDisposable, IJobMasterBackgroundAgentWorker
{
    private AgentWorkerSnapshot agentWorkerSnapshot = null!;

    public string AgentWorkerId => agentWorkerSnapshot.Id;
    public string HostId => agentWorkerSnapshot.HostIdRecord.IdValue;

    public string? WorkerLane => agentWorkerSnapshot.WorkerLane;

    public bool SkipWarmUpTime { get; private set; }

    public IReadOnlyDictionary<JobRecordPriority, int> BucketQty { get; private set; } = null!;

    public JobMasterClusterConnectionConfig ClusterConnConfig { get; private set; } = null!;
    IClusterConnectionConfig IJobMasterBackgroundAgentWorker.ClusterConnConfig => ClusterConnConfig;

    public IJobMasterRuntime? Runtime => JobMasterRuntimeSingleton.Instance;

    public bool GracefulStopRequested { get; internal set; }

    public int TransferBatchSize { get; private set; } = 0;

    public int BucketBufferSize { get; private set; }
    public TimeSpan BucketBufferLeadTime { get; private set; }

    public AgentWorkerRecordMode Mode => agentWorkerSnapshot.Mode.ToRecord();

    public ClusterConfigurationRecordMode ClusterMode { get; private set; } = ClusterConfigurationRecordMode.Active;

    public string ClusterId => ClusterConnConfig.ClusterId;

    public string? AgentConnectionId => agentWorkerSnapshot.AgentConnectionId?.IdValue;

    public IReadOnlyList<BucketRecord> Buckets { get; private set; } = Array.Empty<BucketRecord>();

    public StopControl StopControl { get; private set; } = StopControl.None;

    public IServiceProvider MainServiceProvider { get; private set; } = null!;

    public RunnerLifeCycleCollection RunnerLifeCycles { get; } = new RunnerLifeCycleCollection();

    public IReadOnlyList<IJobMasterRunner> Runners => RunnerLifeCycles.Runners();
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
    public bool MarkedAsStopping => markedAsStopping;
    private volatile bool markedAsStopping;

    public double ParallelismFactor => agentWorkerSnapshot.ParallelismFactor;

    private readonly object mutex = new object();
    private JobMasterLockKeys lockKeys = null!;

    private List<BucketRecord> BucketsCreatedOnRuntime = new List<BucketRecord>();

    // Services
    private IMasterBucketsService masterBucketsService = null!;

    private IJobMasterLogger logger = null!;
    public IJobMasterLogWriter Logger => logger;

    private IJobsExecutionEngineFactory jobsExecutionEngineFactory = null!;

    internal JobMasterBackgroundAgentWorker()
    {
    }

    internal IJobMasterClusterAwareComponentFactory JobMasterClusterAwareAwareFactory => JobMasterClusterAwareComponentFactories.GetFactory(this.ClusterConnConfig.ClusterId);

    private void InitializeDependencies()
    {
        masterBucketsService = this.GetClusterAwareService<IMasterBucketsService>();
        WorkerClusterOperations = this.GetClusterAwareComponent<IWorkerClusterOperations>();

        logger = this.GetClusterAwareService<IJobMasterLogger>();

        jobsExecutionEngineFactory = new JobsExecutionEngineFactory();
    }

    private ClusterConfigurationRecordMode ResolveClusterMode()
        => this.GetClusterAwareService<IMasterClusterConfigurationService>().Get()?.ClusterMode ?? ClusterConfigurationRecordMode.Active;

    private void MarkInitialized()
    {
        // Mark as initialized after all buckets and runners are created
        IsInitialized = true;
        logger.Info("Started JobMasterBackgroundAgentWorker - Initialization complete", JobMasterLogCategory.AgentWorker, this.AgentWorkerId);
    }

    // Before bucket creation: a worker is dead 30 s after its last heartbeat, and creating many buckets takes longer.
    // A Full worker on an Archived cluster acts as a Coordinator, so it keeps no agent connection alive.
    private async Task StartHeartbeatRunnersAsync()
    {
        await StartRunnerAsync<IKeepAliveWorkerRunner>();
        await StartRunnerAsync<IKeepAliveHostRunner>();

        if (ClusterMode != ClusterConfigurationRecordMode.Archived && Mode != AgentWorkerRecordMode.Coordinator && AgentConnectionId != null)
        {
            await StartRunnerAsync<IKeepAliveAgentConnectionRunner>();
        }
    }

    // ValidateClusterDefinitions guarantees every non-Coordinator worker on an Active cluster resolves to a
    // registered agent connection, so agentWorkerSnapshot.AgentConnectionId is never null here.
    private Task CreateOwnBucketsIfExecutingAsync()
        => ClusterMode == ClusterConfigurationRecordMode.Active && Mode is AgentWorkerRecordMode.Full or AgentWorkerRecordMode.Execution
            ? CreateOwnBucketsAsync(agentWorkerSnapshot.AgentConnectionId!)
            : Task.CompletedTask;

    private async Task CreateOwnBucketsAsync(AgentConnectionIdRecord agentConnectionId)
    {
        var buckets = new List<BucketRecord>();
        foreach (var item in this.BucketQty)
        {
            var createdBuckets = await CreateBucketsAsync(item.Key, item.Value, agentConnectionId);
            buckets.AddRange(createdBuckets);

            // Add to BucketsCreatedOnRuntime immediately so GetOrCreateEngine can validate
            foreach (var bucket in createdBuckets)
            {
                this.RegisterRuntimeBucket(bucket);
            }
        }

        // Startup never relies on cached buckets: reading them fresh also updates the copy that the bucket runners read
        // with Get(BucketId), so they find their buckets on the first tick.
        await this.masterBucketsService.QueryAllFreshAsync();

        Buckets = buckets.AsReadOnly();
    }

    private async Task<IList<BucketRecord>> CreateBucketsAsync(JobRecordPriority priority, int qty, AgentConnectionIdRecord agentConnectionId)
    {
        var buckets = new List<BucketRecord>();
        for (int i = 0; i < qty; i++)
        {
            var bucket = await this.masterBucketsService.CreateAsync(agentConnectionId.IdValue, AgentWorkerId, priority);
            buckets.Add(bucket);

            await Task.Delay(JobMasterRandomUtil.GetInt(50, 100));
        }

        return buckets;
    }

    public async Task StartRunnerAsync<TRunner>(TimeSpan? succeedInterval = null) where TRunner : class, IJobMasterRunner
    {
        var runner = JobMasterClusterAwareAwareFactory.CreateRunner<TRunner>(this);
        if (succeedInterval.HasValue)
        {
            runner.OverrideSucceedInterval(succeedInterval.Value);
        }

        await StartRunnerAsync(runner);
    }

    public async Task StartBucketRunnerAsync<TRunner>(BucketRecord bucket) where TRunner : class, IBucketRunner
    {
        if (bucket is null)
        {
            throw new ArgumentNullException(nameof(bucket));
        }

        var connection = ClusterConnConfig.TryGetAgentConnectionConfig(bucket.AgentConnectionId)
            ?? throw new InvalidOperationException($"Agent connection {bucket.AgentConnectionId} of bucket {bucket.Id} not found.");

        var repoType = BucketRunnerRepoType(typeof(TRunner), connection);
        var runner = repoType is null
            ? JobMasterClusterAwareAwareFactory.CreateRunner<TRunner>(this)
            : JobMasterClusterAwareAwareFactory.CreateBucketRunner<TRunner>(repoType, this);

        runner.DefineBucket(bucket);
        await StartRunnerAsync(runner);
    }

    public Task StartRunnerAsync(IJobMasterRunner runner) => new RunnerLifeCycle(this, runner).StartAsync();

    public Task StopRunnerAsync(IJobMasterRunner runner) => RunnerLifeCycles.Find(runner)?.StopAsync() ?? Task.CompletedTask;

    /// <summary>
    /// The repo type a bucket runner role is registered under for <paramref name="connection"/>: its transport side
    /// for an <see cref="ITransportBucketRunner"/>, its execution side for an <see cref="IExecutionBucketRunner"/>, or
    /// <see langword="null"/> for a role tied to neither (registered once per cluster).
    /// </summary>
    internal static string? BucketRunnerRepoType(Type runnerRole, JobMasterAgentConnectionConfig connection)
    {
        if (typeof(ITransportBucketRunner).IsAssignableFrom(runnerRole))
        {
            return connection.TransportConfig.RepoType;
        }

        if (typeof(IExecutionBucketRunner).IsAssignableFrom(runnerRole))
        {
            return connection.ExecutionConfig.RepoType;
        }

        return null;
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
            BucketQty = workerDefinition.BucketQty.ToDictionary(x => x.Key.ToRecord(), x => x.Value),
            TransferBatchSize = workerDefinition.TransferBatchSize,
            BucketBufferSize = workerDefinition.BucketBufferSize,
            BucketBufferLeadTime = workerDefinition.BucketBufferLeadTime,
            BucketAwareSemaphoreSlim = new SemaphoreSlim(qtyOfBuckets),
            SkipWarmUpTime = workerDefinition.SkipWarmUpTime,
        };
        background.agentWorkerSnapshot = agentWorker;
        background.lockKeys = JobMasterLockKeys.For(clusterConfig.ClusterId);

        background.InitializeDependencies();

        return background;
    }

    public async Task StartAsync()
    {
        // Before any runner starts: each runner links its own stop control to this one.
        var runtime = Runtime ?? throw new InvalidOperationException($"Worker {AgentWorkerId} has no runtime to get its stop control from.");
        StopControl = runtime.StopControlFactory.ForWorker(runtime.StopControl);

        ClusterMode = ResolveClusterMode();

        logger.Info("Starting JobMasterBackgroundAgentWorker", JobMasterLogCategory.AgentWorker, this.AgentWorkerId);
        await StartHeartbeatRunnersAsync();
        await CreateOwnBucketsIfExecutingAsync();

        foreach (var loader in JobMasterClusterAwareAwareFactory.GetRunnersLoaders())
        {
            await loader.LoadAsync(this);
        }

        MarkInitialized();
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

        // Before the buckets are marked Lost, so none comes back to this worker. Tried once: the runners are stopping,
        // so nothing retries it, and the hand-over below frees the buckets anyway.
        await MarkAsStoppingAsync();

        // The worker's own stop reaches every runner's loop at once (linked); each runner's stop then waits for its
        // cleanup. None: the worker never started, so it has no runners.
        if (!this.StopControl.IsNone)
        {
            await this.StopControl.StopAsync();
        }

        await Task.WhenAll(this.RunnerLifeCycles.Snapshot().Select(StopLifeCycleAsync));

        await MarkOwnedBucketsAsLostAsync();

        await AckStopSignalsAsync();
    }

    // A failed write mustn't block the stop: logged, and during a graceful stop WorkerStopCoordinatorRunner calls this
    // again every tick until it's saved.
    public async Task MarkAsStoppingAsync()
    {
        if (!this.StopImmediatelyRequested && !this.GracefulStopRequested)
        {
            return;
        }

        var grace = GraceLeft();
        try
        {
            await this.GetClusterAwareService<IMasterAgentWorkersService>().MarkStoppingAsync(this.AgentWorkerId, grace);
            markedAsStopping = true;
        }
        catch (Exception e)
        {
            logger.Error("Couldn't mark the worker as stopping; tried again on the next check.", JobMasterLogCategory.AgentWorker, this.AgentWorkerId, exception: e);
        }
    }

    // RequestGracefulStop is sync, so its first try is too.
    private void MarkAsStopping()
    {
        var grace = GraceLeft();
        try
        {
            this.GetClusterAwareService<IMasterAgentWorkersService>().MarkStopping(this.AgentWorkerId, grace);
            markedAsStopping = true;
        }
        catch (Exception e)
        {
            logger.Error("Couldn't mark the worker as stopping; tried again on the next check.", JobMasterLogCategory.AgentWorker, this.AgentWorkerId, exception: e);
        }
    }

    // Immediate: none. Graceful: what's left of its period, so the saved end stays right on a retry.
    private TimeSpan GraceLeft()
    {
        if (this.StopImmediatelyRequested || !this.GracefulStopRequestedAt.HasValue || !this.GracefulStopPeriod.HasValue)
        {
            return TimeSpan.Zero;
        }

        var end = this.GracefulStopRequestedAt.Value + this.GracefulStopPeriod.Value;
        var left = end - DateTime.UtcNow;
        return left > TimeSpan.Zero ? left : TimeSpan.Zero;
    }

    // The stop is done and the buckets are handed over: a stop signal for this worker is done with. Read from memory,
    // so only one this process already saw is acked; one sent later expires on its own (worker IDs aren't reused).
    private async Task AckStopSignalsAsync()
    {
        try
        {
            var signalService = this.GetClusterAwareService<IMasterSignalService>();
            await AckStopSignalAsync(signalService, SignalType.WorkerImmediateStop);
            await AckStopSignalAsync(signalService, SignalType.WorkerGracefulStop);
        }
        catch (Exception e)
        {
            logger.Warn("Couldn't ack the worker's stop signals; they expire on their own.", JobMasterLogCategory.AgentWorker, this.AgentWorkerId, exception: e);
        }
    }

    private async Task AckStopSignalAsync(IMasterSignalService signalService, SignalType type)
    {
        var signals = await signalService.GetAsync(type, this.AgentWorkerId);
        if (signals.Count == 0)
        {
            return;
        }

        var resourceIds = new List<string> { this.AgentWorkerId };
        await signalService.AckAsync(type, resourceIds);
    }

    private async Task StopLifeCycleAsync(RunnerLifeCycle lifeCycle)
    {
        try
        {
            await lifeCycle.StopAsync();
        }
        catch (Exception e)
        {
            // One runner's failed cleanup mustn't skip the others or the bucket hand-over.
            logger.Error($"Runner {lifeCycle.Runner.GetType().Name} failed to stop.", JobMasterLogCategory.AgentWorker, this.AgentWorkerId, exception: e);
        }
    }

    // The worker is going away: hand every bucket it still owns to another worker now (draining ones included, so
    // their drain restarts elsewhere) instead of waiting for the dead-worker detection.
    private async Task MarkOwnedBucketsAsLostAsync()
    {
        var buckets = await this.masterBucketsService.QueryAllFreshAsync();
        foreach (var bucket in SelectBucketsToHandOver(buckets, this.AgentWorkerId))
        {
            await WorkerClusterOperations.MarkBucketAsLostAsync(bucket);
        }
    }

    internal static IList<BucketRecord> SelectBucketsToHandOver(IEnumerable<BucketRecord> buckets, string agentWorkerId) =>
        buckets
            .Where(b => b.AgentWorkerId == agentWorkerId)
            .Where(b => b.Status is not (BucketRecordStatus.Lost or BucketRecordStatus.ReadyToDelete))
            .ToList();

    public void RequestGracefulStop(TimeSpan? period = null)
    {
        // The request was already checked where it was accepted (the service): a short period here is fixed, not refused.
        var gracefulStopPeriod = period ?? JobMasterConstants.DefaultGracefulStopPeriod;
        if (gracefulStopPeriod < JobMasterConstants.MinGracefulStopPeriod)
        {
            logger.Warn($"Graceful stop period {gracefulStopPeriod} is under the minimum; using {JobMasterConstants.MinGracefulStopPeriod}.",
                JobMasterLogCategory.AgentWorker, this.AgentWorkerId);
            gracefulStopPeriod = JobMasterConstants.MinGracefulStopPeriod;
        }

        this.GracefulStopRequestedAt = DateTime.UtcNow;
        this.GracefulStopPeriod = gracefulStopPeriod;
        MarkAsStopping();

        foreach (var bucket in this.BucketsCreatedOnRuntime)
        {
            if (bucket.Status == BucketRecordStatus.Active)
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

    public IJobsExecutionEngine GetOrCreateEngine(StopControl runnerStopControl, JobRecordPriority priority, string bucketId)
    {
        var bucket = BucketsCreatedOnRuntime.FirstOrDefault(b => b.Id == bucketId);
        if (bucket is null)
        {
            throw new ArgumentException("Bucket not found");
        }

        return jobsExecutionEngineFactory.GetOrCreate(this, runnerStopControl, priority.ToPublic(), bucketId);
    }

    public IJobSavePendingOperation CreateJobSavePendingOperation(string bucketId) => new JobSavePendingOperation(this, bucketId);

    public IRecurringScheduleSavePendingOperation CreateRecurringScheduleSavePendingOperation() => new RecurringScheduleSavePendingOperation(this);

    public void RegisterRuntimeBucket(BucketRecord bucket)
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
