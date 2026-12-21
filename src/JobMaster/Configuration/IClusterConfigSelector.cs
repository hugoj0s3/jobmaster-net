using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Keys;
using Microsoft.Extensions.Configuration;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

namespace JobMaster.Configuration;

/// <summary>
/// Fluent configuration entry point for a JobMaster cluster.
/// Use this selector during DI setup to define the cluster identity, behavior limits,
/// messaging settings, workers, and agent connections.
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
public interface IClusterConfigSelector : IBaseClusterConfigSelector<IClusterConfigSelector>
{
    /// <summary>
    /// Sets the default maximum execution time allowed for a single job.
    /// When it passes, <see cref="JobContext.CancellationToken"/> is cancelled. A handler that stops then counts as a
    /// failed attempt and is retried like any other failure; one that ignores the token keeps running.
    /// Default: <see cref="JobMasterDefaults.DefaultJobTimeout"/> (1 minute).
    /// </summary>
    /// <param name="defaultJobTimeout">The maximum allowed execution duration per job.</param>
    public IClusterConfigSelector DefaultJobTimeout(TimeSpan defaultJobTimeout);

    /// <inheritdoc cref="DefaultJobTimeout"/>
    [Obsolete("Use DefaultJobTimeout instead.")]
    public IClusterConfigSelector ClusterDefaultJobTimeout(TimeSpan defaultJobTimeout);

    /// <summary>
    /// Sets the look-ahead window within which jobs are dispatched from the Master to a bucket.
    /// Jobs scheduled beyond this threshold remain held on the Master until they fall within the window.
    /// Default: <see cref="JobMasterDefaults.TransientThreshold"/> (10 minutes). Maximum: 24 hours, checked at startup.
    /// </summary>
    /// <param name="transientThreshold">The look-ahead dispatch window.</param>
    public IClusterConfigSelector TransientThreshold(TimeSpan transientThreshold);

    /// <inheritdoc cref="TransientThreshold"/>
    [Obsolete("Use TransientThreshold instead.")]
    public IClusterConfigSelector ClusterTransientThreshold(TimeSpan transientThreshold);

    /// <summary>
    /// Sets the maximum number of automatic retries for a failed job before it is permanently marked as failed.
    /// Default: <see cref="JobMasterDefaults.MaxRetryCount"/> (3 retries).
    /// </summary>
    /// <param name="defaultMaxRetryCount">The number of retry attempts allowed per job; 0 or more.</param>
    public IClusterConfigSelector DefaultMaxRetryCount(int defaultMaxRetryCount);

    /// <inheritdoc cref="DefaultMaxRetryCount"/>
    [Obsolete("Use DefaultMaxRetryCount instead.")]
    public IClusterConfigSelector ClusterDefaultMaxRetryCount(int defaultMaxRetryCount);

    /// <summary>
    /// Sets the wait before each retry of a failed job: the first delay before the first retry, and so on; the last
    /// delay repeats for every later retry. Each delay must be at least <see cref="JobMasterLimits.MinRetryDelay"/>.
    /// Default: <see cref="JobMasterDefaults.RetryDelays"/>. A retry interceptor can keep these with
    /// <see cref="JobRetryDecision.UseRetryDelays"/>.
    /// </summary>
    public IClusterConfigSelector RetryDelays(params TimeSpan[] delays);

    /// <summary>
    /// Intercepts the retry after each failed attempt with retries left: retry after another delay, keep
    /// <see cref="RetryDelays"/>, or stop early (see <see cref="JobRetryDecision"/>). It never adds attempts:
    /// <c>MaxNumberOfRetries</c> (per job, or <see cref="DefaultMaxRetryCount"/>) still caps them. Runs on the worker
    /// that ran the job; keep it fast, and use <see cref="InterceptRetry{TInterceptor}"/> for anything that needs
    /// dependencies or I/O. If it throws, the job is retried using <see cref="RetryDelays"/>. Only one retry
    /// interceptor per cluster.
    /// </summary>
    public IClusterConfigSelector InterceptRetry(Func<JobRetryContext, JobRetryDecision> interceptor);

    /// <summary>
    /// Like <see cref="InterceptRetry(Func{JobRetryContext, JobRetryDecision})"/>, with an
    /// <see cref="IJobMasterRetryInterceptor"/> resolved from DI in a new scope for each failed attempt (registered as
    /// scoped unless you registered it yourself). Only one retry interceptor per cluster.
    /// </summary>
    public IClusterConfigSelector InterceptRetry<TInterceptor>() where TInterceptor : class, IJobMasterRetryInterceptor;

    /// <summary>
    /// Sets the maximum byte size for job messages exchanged through the messaging layer.
    /// Jobs whose payload exceeds this limit will be rejected at submission time.
    /// The limit can't be disabled; set a higher value to allow larger messages.
    /// Default: <see cref="JobMasterDefaults.MaxMessageByteSize"/> (128 KB).
    /// </summary>
    /// <param name="maxMessageByteSize">The maximum message size in bytes; must be greater than 0.</param>
    public IClusterConfigSelector MaxMessageByteSize(int maxMessageByteSize);

    /// <inheritdoc cref="MaxMessageByteSize"/>
    [Obsolete("Use MaxMessageByteSize instead.")]
    public IClusterConfigSelector ClusterMaxMessageByteSize(int maxMessageByteSize);

    /// <summary>
    /// Sets the IANA time zone ID used when evaluating recurring job schedules (e.g. cron expressions).
    /// Example values: "America/New_York", "Europe/London", "UTC".
    /// Default: the time zone saved for this cluster, or the machine's own the first time the cluster starts.
    /// If you don't set it and the machine's time zone differs from the saved one, your app fails at startup.
    /// </summary>
    /// <param name="ianaTimeZoneId">A valid IANA time zone identifier.</param>
    public IClusterConfigSelector IanaTimeZoneId(string ianaTimeZoneId);

    /// <inheritdoc cref="IanaTimeZoneId"/>
    [Obsolete("Use IanaTimeZoneId instead.")]
    public IClusterConfigSelector ClusterIanaTimeZoneId(string ianaTimeZoneId);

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
    public IClusterConfigSelector DataRetentionTtl(TimeSpan dataRetentionTtl, string? targetArchivedClusterId = null);

    /// <summary>
    /// Disables automatic data purging for this cluster. Executed jobs, inactive recurring schedules,
    /// and JobMaster logs are kept indefinitely.
    /// </summary>
    public IClusterConfigSelector RetainDataForever();

    /// <summary>
    /// Disables the specified priority level for this cluster.
    /// Once disabled: no execution bucket is created for this priority at startup;
    /// any job handler or static recurring schedule configured for this priority throws at startup;
    /// and scheduling a job at this priority throws at scheduling time.
    /// <see cref="JobPriority.Medium"/> cannot be disabled — it is the fallback for all
    /// handlers that do not declare a <see cref="JobMasterPriorityAttribute"/>.
    /// </summary>
    /// <param name="priority">The priority to disable. Must not be <see cref="JobPriority.Medium"/>.</param>
    public IClusterConfigSelector DisablePriority(JobPriority priority);

    /// <summary>
    /// Registers a worker that picks up and executes jobs for this cluster.
    /// </summary>
    /// <param name="workerName">Optional logical name for this worker instance.</param>
    /// <param name="agentConnectionName">The name of the agent connection this worker belongs to. Required when more than one agent connection is registered.</param>
    /// <param name="transferBatchSize">
    /// Number of jobs pulled from the master DB per transfer cycle.
    /// Higher values reduce round-trip overhead at the cost of more memory per cycle.
    /// Default: <see cref="JobMasterDefaults.Worker.TransferBatchSize"/> (1000).
    /// </param>
    /// <param name="bucketBufferSize">
    /// Maximum number of jobs each bucket of the worker holds in memory, ready to run.
    /// A larger buffer keeps the worker busier during bursts but uses more memory.
    /// Default: <see cref="JobMasterDefaults.Worker.BucketBufferSize"/> (250).
    /// </param>
    public IAgentWorkerSelector AddWorker(string? workerName = null, string? agentConnectionName = null, int transferBatchSize = 1000, int bucketBufferSize = 250);

    /// <summary>
    /// Registers an agent connection that allows this cluster to communicate with a remote worker node.
    /// The repository type and connection string can be provided directly or configured via the returned selector.
    /// </summary>
    /// <param name="agentConnectionName">The logical name for this agent connection.</param>
    /// <param name="repoType">Optional repository type identifier (e.g. the database driver to use).</param>
    /// <param name="cnnString">Optional connection string for the agent's data store.</param>
    public IAgentConnectionConfigSelector AddAgentConnectionConfig(
        string agentConnectionName,
        string? repoType = null,
        string? cnnString = null);

    /// <summary>
    /// Sets the operational mode of this cluster.
    /// Default: <see cref="JobMasterDefaults.DefaultClusterMode"/> (<see cref="ClusterMode.Active"/>).
    /// See <see cref="ClusterMode"/> for a description of each mode.
    /// </summary>
    /// <param name="mode">The desired cluster mode.</param>
    public IClusterConfigSelector Mode(ClusterMode mode);

    /// <inheritdoc cref="Mode"/>
    [Obsolete("Use Mode instead.")]
    public IClusterConfigSelector ClusterMode(ClusterMode mode);

    /// <summary>
    /// Sets this cluster to <see cref="ClusterMode.Migrating"/>: it starts no new jobs, and its waiting jobs and
    /// recurring schedules are moved to the target and run there. Jobs already handed to its workers finish here.
    /// <para>
    /// Use this instead of <see cref="Mode"/>: a Migrating cluster without a target fails at startup.
    /// </para>
    /// </summary>
    /// <param name="targetActiveClusterId">
    /// Id of the <see cref="ClusterMode.Active"/> cluster, configured in this app, that takes over the work.
    /// Checked at startup.
    /// </param>
    public IClusterConfigSelector MigrateTo(string targetActiveClusterId);

    /// <summary>
    /// Sets this cluster to <see cref="ClusterMode.Archived"/>: it keeps history only and accepts no new jobs or
    /// recurring schedules. Scheduling or rescheduling on it throws an <see cref="System.InvalidOperationException"/>.
    /// <para>
    /// <paramref name="targetActiveClusterId"/> is a fallback for work still on this cluster: its unfinished jobs and
    /// active recurring schedules, including any that arrive later, are moved there and run there. That needs one
    /// worker of this cluster, running in an app that also configures the target.
    /// </para>
    /// <para>Without a target, your app fails at startup if this cluster still has unfinished jobs or recurring schedules.</para>
    /// </summary>
    /// <param name="targetActiveClusterId">
    /// Optional id of an <see cref="ClusterMode.Active"/> cluster, configured in this app, that takes over the
    /// unfinished jobs and active recurring schedules. Checked at startup.
    /// </param>
    public IClusterConfigSelector SetAsArchived(string? targetActiveClusterId = null);

    /// <summary>
    /// Switches this cluster to standalone mode, where the master and worker run in the same process.
    /// In standalone mode no separate agent connection is needed.
    /// Returns a selector to apply standalone-specific settings.
    /// </summary>
    public IClusterStandaloneConfigSelector UseStandaloneCluster();

    /// <summary>
    /// Bootstraps the full cluster configuration from an <see cref="IConfiguration"/> section,
    /// mirroring what the fluent API exposes. The section should match the cluster JSON schema.
    /// </summary>
    /// <param name="section">The configuration section to bind (e.g. <c>builder.Configuration.GetSection("JobMaster:Cluster")</c>).</param>
    public IClusterConfigSelector ConfigFromJson(IConfiguration section);

    /// <summary>
    /// Bootstraps the full cluster configuration from a raw JSON string or a JSON file path.
    /// If the value ends with <c>.json</c> or resolves to an existing file it is loaded from disk;
    /// otherwise the value is treated as a raw JSON string.
    /// </summary>
    /// <param name="jsonOrFilePath">A raw JSON string or an absolute/relative path to a <c>.json</c> file.</param>
    public IClusterConfigSelector ConfigFromJson(string jsonOrFilePath);

    /// <summary>
    /// Bootstraps the full cluster configuration by deserializing a JSON stream.
    /// Useful for loading configuration from embedded resources or other <see cref="Stream"/> sources.
    /// </summary>
    /// <param name="stream">A readable stream containing JSON that matches the cluster JSON schema.</param>
    public IClusterConfigSelector ConfigFromJson(Stream stream);

    internal IAgentConnectionConfigSelector AddAgentConnectionConfig(
        string agentConnectionName,
        string? repoType,
        string? cnnString,
        JobMasterConfigDictionary? additionalConnConfig);

    /// <summary>
    /// Enables a debug JSONL file logger that appends structured log entries to a local file.
    /// Useful for diagnosing cluster behaviour during development.
    /// </summary>
    /// <param name="filePath">The absolute or relative path of the output file.</param>
    /// <param name="maxBufferItems">Maximum number of log items to buffer before flushing. Default: 500.</param>
    /// <param name="flushInterval">How often the buffer is flushed to disk. Defaults to a reasonable internal interval when null.</param>
    public IClusterConfigSelector DebugJsonlFileLogger(string filePath, int maxBufferItems = 500, TimeSpan? flushInterval = null);
    
    internal IClusterConfigSelector EnableMirrorLog(Action<LogRecord> mirrorLog);
}
