using JobMaster.Sdk.Cancellation;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Services;

namespace JobMaster.Sdk.Runners;

/// <summary>
/// A background worker as its runners and loaders see it: what it is, its buckets, its stop state, the cluster's
/// services, and how to start and stop runners on it.
/// </summary>
public interface IJobMasterBackgroundAgentWorker
{
    string ClusterId { get; }

    /// <summary>The connection config of the worker's cluster.</summary>
    IClusterConnectionConfig ClusterConnConfig { get; }

    string AgentWorkerId { get; }
    string HostId { get; }
    string? WorkerLane { get; }
    AgentWorkerRecordMode Mode { get; }

    /// <summary>The cluster's mode when the worker started.</summary>
    ClusterConfigurationRecordMode ClusterMode { get; }

    /// <summary>The worker's agent connection, or <see langword="null"/> for a coordinator worker.</summary>
    string? AgentConnectionId { get; }

    /// <summary>How many buckets the worker creates for each priority.</summary>
    IReadOnlyDictionary<JobRecordPriority, int> BucketQty { get; }

    /// <summary>The worker's own buckets, created before the loaders run. Empty for workers that don't execute jobs.</summary>
    IReadOnlyList<BucketRecord> Buckets { get; }

    int TransferBatchSize { get; }
    int BucketBufferSize { get; }
    TimeSpan BucketBufferLeadTime { get; }
    double ParallelismFactor { get; }

    /// <summary>The worker's level of the stop tree; each runner's is linked to it.</summary>
    StopControl StopControl { get; }

    /// <summary>Whether the worker finished starting: its buckets are created and every loader ran.</summary>
    bool IsInitialized { get; }

    bool IsOnWarmUpTime();

    bool GracefulStopRequested { get; }
    DateTime? GracefulStopRequestedAt { get; }
    TimeSpan? GracefulStopPeriod { get; }
    bool StopImmediatelyRequested { get; }

    /// <summary>Whether the worker's stop is saved on its record (<see cref="Models.AgentWorkerRecord.StoppingSince"/>).</summary>
    bool MarkedAsStopping { get; }

    /// <summary>
    /// Saves the stop on the worker's record, with the grace left (zero for an immediate stop), so the worker gets no
    /// lost buckets. A failure is logged; call it again until <see cref="MarkedAsStopping"/>. Does nothing while the
    /// worker isn't stopping.
    /// </summary>
    Task MarkAsStoppingAsync();

    /// <summary>Job and bucket transitions done the engine's way (locks, fresh reads, retries).</summary>
    IWorkerClusterOperations WorkerClusterOperations { get; }

    T GetClusterAwareService<T>() where T : class, IJobMasterClusterAwareService;
    T GetClusterAwareRepository<T>() where T : class;
    T GetClusterAwareComponent<T>() where T : class, IJobMasterClusterAwareComponent;

    /// <summary>The runners running on the worker.</summary>
    IReadOnlyList<IJobMasterRunner> Runners { get; }

    /// <summary>Creates the registered runner for <typeparamref name="TRunner"/> and starts it.</summary>
    /// <param name="succeedInterval">How long the runner waits after a successful tick, or <see langword="null"/> for its default.</param>
    Task StartRunnerAsync<TRunner>(TimeSpan? succeedInterval = null) where TRunner : class, IJobMasterRunner;

    /// <summary>
    /// Creates the runner registered for <typeparamref name="TRunner"/> under the bucket's repo type (see
    /// <see cref="ITransportBucketRunner"/> and <see cref="IExecutionBucketRunner"/>), gives it the bucket and starts it.
    /// </summary>
    Task StartBucketRunnerAsync<TRunner>(BucketRecord bucket) where TRunner : class, IBucketRunner;

    /// <summary>Starts a runner created by the caller, such as a fallback bucket's execution runner.</summary>
    Task StartRunnerAsync(IJobMasterRunner runner);

    /// <summary>
    /// Stops <paramref name="runner"/> and waits, for a bounded time, for its <see cref="IJobMasterRunner.OnStopAsync"/>.
    /// A runner may stop itself from its own tick.
    /// </summary>
    Task StopRunnerAsync(IJobMasterRunner runner);

    /// <summary>The jobs execution engine of the bucket, or <see langword="null"/> if none was created on this worker.</summary>
    IJobsExecutionEngine? GetEngine(string bucketId);

    /// <summary>
    /// Returns the bucket's jobs execution engine, creating it on first use. One engine exists per bucket;
    /// it stops with <paramref name="runnerStopControl"/>.
    /// </summary>
    IJobsExecutionEngine GetOrCreateEngine(StopControl runnerStopControl, JobRecordPriority priority, string bucketId);

    /// <summary>The runtime the worker runs in, or <see langword="null"/> when it isn't running in one.</summary>
    IJobMasterRuntime? Runtime { get; }

    /// <summary>The application's service provider, where job handlers are resolved.</summary>
    IServiceProvider MainServiceProvider { get; }

    /// <summary>Writes the cluster's logs.</summary>
    IJobMasterLogWriter Logger { get; }

    Task StartAsync();
    Task StopImmediatelyAsync();

    /// <summary>
    /// Graceful stop: takes no new jobs and runs the ones it has for <paramref name="period"/> (default
    /// <see cref="JobMasterConstants.DefaultGracefulStopPeriod"/>; one under
    /// <see cref="JobMasterConstants.MinGracefulStopPeriod"/> is raised to it, with a warning), then stops immediately.
    /// </summary>
    void RequestGracefulStop(TimeSpan? period = null);

    /// <summary>The slots bucket runners take for a tick.</summary>
    SemaphoreSlim BucketAwareSemaphoreSlim { get; }

    /// <summary>The slots the other runners take for a tick.</summary>
    SemaphoreSlim MainSemaphoreSlim { get; }

    /// <summary>The life cycles of the runners running on this worker.</summary>
    RunnerLifeCycleCollection RunnerLifeCycles { get; }

    /// <summary>Creates the operation that saves pending-save jobs on master for <paramref name="bucketId"/>.</summary>
    IJobSavePendingOperation CreateJobSavePendingOperation(string bucketId);

    /// <summary>Creates the operation that saves pending-save recurring schedules on master.</summary>
    IRecurringScheduleSavePendingOperation CreateRecurringScheduleSavePendingOperation();

    /// <summary>Adds a bucket created while the worker runs (such as a fallback bucket) to the worker's buckets.</summary>
    void RegisterRuntimeBucket(BucketRecord bucket);
}
