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
}
