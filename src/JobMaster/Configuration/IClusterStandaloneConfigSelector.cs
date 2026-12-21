using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Sdk;

namespace JobMaster.Configuration;

/// <summary>
/// Fluent configuration for a cluster running in standalone mode.
/// In standalone mode the master scheduler and the worker run in the same process —
/// no separate agent connection or messaging infrastructure is required.
/// All methods return the same selector instance to allow method chaining.
/// <para>
/// The cluster's settings are saved with it and shared by every app that uses it: <c>DefaultJobTimeout</c>,
/// <c>TransientThreshold</c>, <c>DefaultMaxRetryCount</c>, <c>MaxMessageByteSize</c>, <c>IanaTimeZoneId</c>,
/// <c>DataRetentionTtl</c> and the mode. A setting you don't set keeps its saved value (its default the first time
/// the cluster starts). One you set replaces the saved value, so if apps set different values, the last one to start
/// wins. An app that only adds jobs, or only hosts the API, can set nothing but the connection.
/// The retry delays and interceptor are not saved: each app that runs jobs retries by its own.
/// </para>
/// </summary>
public interface IClusterStandaloneConfigSelector
{
    /// <summary>
    /// Marks this cluster as the default cluster.
    /// When multiple clusters are registered, the default is used whenever no explicit cluster ID is specified.
    /// </summary>
    public IClusterStandaloneConfigSelector SetAsDefault();

    /// <summary>
    /// Sets the unique identifier for this cluster.
    /// This ID is used to route jobs and distinguish clusters in a multi-cluster setup.
    /// </summary>
    /// <param name="clusterId">A unique string that identifies this cluster.</param>
    public IClusterStandaloneConfigSelector ClusterId(string clusterId);

    /// <summary>
    /// Sets the default maximum execution time allowed for a single job.
    /// When it passes, <see cref="JobContext.CancellationToken"/> is cancelled. A handler that stops then counts as a
    /// failed attempt and is retried like any other failure; one that ignores the token keeps running.
    /// Default: <see cref="JobMasterDefaults.DefaultJobTimeout"/> (1 minute).
    /// </summary>
    /// <param name="defaultJobTimeout">The maximum allowed execution duration per job.</param>
    public IClusterStandaloneConfigSelector DefaultJobTimeout(TimeSpan defaultJobTimeout);

    /// <inheritdoc cref="DefaultJobTimeout"/>
    [Obsolete("Use DefaultJobTimeout instead.")]
    public IClusterStandaloneConfigSelector ClusterDefaultJobTimeout(TimeSpan defaultJobTimeout);

    /// <summary>
    /// Sets the look-ahead window within which jobs are dispatched from the Master to a bucket.
    /// Jobs scheduled beyond this threshold remain held on the Master until they fall within the window.
    /// Default: <see cref="JobMasterDefaults.TransientThreshold"/> (10 minutes). Maximum: 24 hours, checked at startup.
    /// </summary>
    /// <param name="transientThreshold">The look-ahead dispatch window.</param>
    public IClusterStandaloneConfigSelector TransientThreshold(TimeSpan transientThreshold);

    /// <inheritdoc cref="TransientThreshold"/>
    [Obsolete("Use TransientThreshold instead.")]
    public IClusterStandaloneConfigSelector ClusterTransientThreshold(TimeSpan transientThreshold);

    /// <summary>
    /// Sets the maximum number of automatic retries for a failed job before it is permanently marked as failed.
    /// Default: <see cref="JobMasterDefaults.MaxRetryCount"/> (3 retries).
    /// </summary>
    /// <param name="defaultMaxRetryCount">The number of retry attempts allowed per job; 0 or more.</param>
    public IClusterStandaloneConfigSelector DefaultMaxRetryCount(int defaultMaxRetryCount);

    /// <inheritdoc cref="DefaultMaxRetryCount"/>
    [Obsolete("Use DefaultMaxRetryCount instead.")]
    public IClusterStandaloneConfigSelector ClusterDefaultMaxRetryCount(int defaultMaxRetryCount);

    /// <inheritdoc cref="IClusterConfigSelector.RetryDelays"/>
    public IClusterStandaloneConfigSelector RetryDelays(params TimeSpan[] delays);

    /// <inheritdoc cref="IClusterConfigSelector.InterceptRetry(Func{JobRetryContext, JobRetryDecision})"/>
    public IClusterStandaloneConfigSelector InterceptRetry(Func<JobRetryContext, JobRetryDecision> interceptor);

    /// <inheritdoc cref="IClusterConfigSelector.InterceptRetry{TInterceptor}"/>
    public IClusterStandaloneConfigSelector InterceptRetry<TInterceptor>() where TInterceptor : class, IJobMasterRetryInterceptor;

    /// <summary>
    /// Sets the maximum byte size for job messages exchanged through the internal pipeline.
    /// Jobs whose payload exceeds this limit will be rejected at submission time.
    /// The limit can't be disabled; set a higher value to allow larger messages.
    /// Default: <see cref="JobMasterDefaults.MaxMessageByteSize"/> (128 KB).
    /// </summary>
    /// <param name="maxMessageByteSize">The maximum message size in bytes; must be greater than 0.</param>
    public IClusterStandaloneConfigSelector MaxMessageByteSize(int maxMessageByteSize);

    /// <inheritdoc cref="MaxMessageByteSize"/>
    [Obsolete("Use MaxMessageByteSize instead.")]
    public IClusterStandaloneConfigSelector ClusterMaxMessageByteSize(int maxMessageByteSize);

    /// <summary>
    /// Sets the IANA time zone ID used when evaluating recurring job schedules (e.g. cron expressions).
    /// Example values: "America/New_York", "Europe/London", "UTC".
    /// Default: the time zone saved for this cluster, or the machine's own the first time the cluster starts.
    /// If you don't set it and the machine's time zone differs from the saved one, your app fails at startup.
    /// </summary>
    /// <param name="ianaTimeZoneId">A valid IANA time zone identifier.</param>
    public IClusterStandaloneConfigSelector IanaTimeZoneId(string ianaTimeZoneId);

    /// <inheritdoc cref="IanaTimeZoneId"/>
    [Obsolete("Use IanaTimeZoneId instead.")]
    public IClusterStandaloneConfigSelector ClusterIanaTimeZoneId(string ianaTimeZoneId);

    /// <summary>
    /// Sets the cluster-wide data retention window (TTL) for executed jobs, inactive recurring
    /// schedules, and JobMaster logs, keeping dashboards consistent (e.g. a failed job remains
    /// alongside its logs until both are purged together).
    /// Default: <see cref="JobMasterDefaults.DataRetentionTtl"/> (infinite — no automatic purge).
    /// </summary>
    /// <param name="dataRetentionTtl">
    /// The retention window. Must be ≥ <see cref="JobMasterLimits.MinDataRetentionTtl"/> (10 minutes) when positive.
    /// Zero or negative is accepted as infinite retention (equivalent to <see cref="RetainDataForever"/>).
    /// Throws <see cref="ArgumentException"/> for positive values under 10 minutes.
    /// </param>
    /// <param name="targetArchivedClusterId">
    /// Optional id of a cluster that keeps the history: finished jobs and ended recurring schedules are moved there
    /// instead of being deleted. Without it, they are deleted, and a target saved earlier is cleared: set the same
    /// target in every app that sets the retention of this cluster.
    /// The target must be a <see cref="ClusterMode.Archived"/> cluster configured in this app; checked at startup.
    /// The target is saved with this cluster, and an app that sets no retention uses the saved one. If that app doesn't
    /// configure the target, its workers delete nothing: the data is kept here and an error is logged.
    /// </param>
    public IClusterStandaloneConfigSelector DataRetentionTtl(TimeSpan dataRetentionTtl, string? targetArchivedClusterId = null);

    /// <inheritdoc cref="DataRetentionTtl"/>
    [Obsolete("Use DataRetentionTtl instead.")]
    public IClusterStandaloneConfigSelector ClusterDataRetentionTtl(TimeSpan dataRetentionTtl, string? targetArchivedClusterId = null);

    /// <summary>
    /// Disables automatic data purging for this cluster. Executed jobs, inactive recurring schedules,
    /// and JobMaster logs are kept indefinitely.
    /// </summary>
    public IClusterStandaloneConfigSelector RetainDataForever();

    /// <summary>
    /// Disables the specified priority level for this cluster.
    /// Once disabled: no execution bucket is created for this priority at startup;
    /// any job handler or static recurring schedule configured for this priority throws at startup;
    /// and scheduling a job at this priority throws at scheduling time.
    /// <see cref="JobPriority.Medium"/> cannot be disabled — it is the fallback for all
    /// handlers that do not declare a <see cref="JobMasterPriorityAttribute"/>.
    /// </summary>
    /// <param name="priority">The priority to disable. Must not be <see cref="JobPriority.Medium"/>.</param>
    public IClusterStandaloneConfigSelector DisablePriority(JobPriority priority);

    /// <summary>
    /// Registers an in-process worker that picks up and executes jobs for this standalone cluster.
    /// </summary>
    /// <param name="workerName">Optional logical name for this worker instance.</param>
    /// <param name="workerLane">
    /// The lane this worker runs (e.g. "email", "reports"; letters, digits, hyphens, underscores; max 25 chars). It
    /// runs only jobs with that lane.
    /// Default: null — the worker runs jobs that have no lane.
    /// </param>
    /// <param name="parallelismFactor">
    /// Scales how many jobs this worker runs at once, for every priority (see
    /// <see cref="IAgentWorkerSelector.ParallelismFactor"/>). Default: the machine's processor count, capped at
    /// <see cref="JobMasterDefaults.Worker.MaxParallelismFactor"/>.
    /// </param>
    /// <param name="batchSize">Number of jobs pulled per transfer cycle. Default: 250.</param>
    public IClusterStandaloneConfigSelector AddWorker(
        string? workerName = null,
        string? workerLane = null,
        double? parallelismFactor = null,
        int batchSize = 250);

    /// <summary>
    /// Sets the operational mode of this cluster.
    /// Default: <see cref="JobMasterDefaults.DefaultClusterMode"/> (<see cref="ClusterMode.Active"/>).
    /// See <see cref="ClusterMode"/> for a description of each mode.
    /// </summary>
    /// <param name="mode">The desired cluster mode.</param>
    public IClusterStandaloneConfigSelector Mode(ClusterMode mode);

    /// <inheritdoc cref="Mode"/>
    [Obsolete("Use Mode instead.")]
    public IClusterStandaloneConfigSelector ClusterMode(ClusterMode mode);

    /// <inheritdoc cref="IClusterConfigSelector.MigrateTo"/>
    public IClusterStandaloneConfigSelector MigrateTo(string targetActiveClusterId);

    /// <inheritdoc cref="MigrateTo"/>
    [Obsolete("Use MigrateTo instead.")]
    public IClusterStandaloneConfigSelector ClusterMigrateTo(string targetActiveClusterId);

    /// <inheritdoc cref="IClusterConfigSelector.SetAsArchived"/>
    public IClusterStandaloneConfigSelector SetAsArchived(string? targetActiveClusterId = null);

    internal IClusterStandaloneConfigSelector ClusterConnString(string connString);
    internal IClusterStandaloneConfigSelector ClusterRepoType(string repoType);

    internal IClusterStandaloneConfigSelector ClusterAdditionalConfig(JobMasterConfigDictionary additionalConfig);
}
