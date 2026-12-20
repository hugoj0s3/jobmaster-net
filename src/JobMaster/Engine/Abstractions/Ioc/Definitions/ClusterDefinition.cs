using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

namespace JobMaster.Engine.Abstractions.Ioc.Definitions;

internal sealed class ClusterDefinition
{
    public string? ClusterId { get; set; }

    public ISet<JobPriority> DisabledPriorities { get; } = new HashSet<JobPriority>();
    
    public string? RepoType { get; set; }
    public string? ConnString { get; set; }
    public JobMasterConfigDictionary? AdditionalConnConfig { get; set; }
    
    public JobMasterConfigDictionary? AdditionalConfig { get; set; }
    public int? DefaultMaxRetryCount { get; private set; }
    public TimeSpan? DefaultJobTimeout { get; set; }
    public int? MaxMessageByteSize { get; private set; }
    public string? IanaTimeZoneId { get; set; }
    public TimeSpan? TransientThreshold { get; set; }
    public TimeSpan? DataRetentionTtl { get; set; }
    public string? TargetArchivedClusterId { get; set; }
    public string? TargetActiveClusterId { get; set; }

    public ClusterMode? ClusterMode { get; set; }
    
    public bool IsDefault { get; set; }
    
    public IList<AgentConnectionDefinition> AgentConnections { get; set; } = new List<AgentConnectionDefinition>();
    public IList<WorkerDefinition> Workers { get; set; } = new List<WorkerDefinition>();
    public Action<LogRecord>? MirrorLog { get; set; }
    public string? MirrorLogFilePath { get; set; }
    public int? MirrorLogMaxBufferItems { get; set; }
    public TimeSpan? MirrorLogFlushInterval { get; set; }
    
    public bool? IsStandalone { get; set; }

    // API-only clusters: nothing in the process plans in its local zone, and the API selector can't set it.
    internal bool AllowOmittedTimeZone { get; set; }

    public IReadOnlyList<TimeSpan>? RetryDelays { get; private set; }
    public Func<JobRetryContext, JobRetryDecision>? RetryInterceptor { get; private set; }
    public Type? RetryInterceptorType { get; private set; }

    // Shared by both selectors' DefaultMaxRetryCount (and ConfigFromJson).
    public void SetDefaultMaxRetryCount(int defaultMaxRetryCount)
    {
        if (defaultMaxRetryCount < 0)
            throw new ArgumentException(
                $"DefaultMaxRetryCount cannot be negative (got {defaultMaxRetryCount}).", nameof(defaultMaxRetryCount));

        DefaultMaxRetryCount = defaultMaxRetryCount;
    }

    // Shared by both selectors' MaxMessageByteSize (and ConfigFromJson).
    public void SetMaxMessageByteSize(int maxMessageByteSize)
    {
        if (maxMessageByteSize <= 0)
            throw new ArgumentException(
                $"MaxMessageByteSize must be greater than 0 (got {maxMessageByteSize}). The limit can't be disabled; " +
                "set a higher value to allow larger messages.",
                nameof(maxMessageByteSize));

        MaxMessageByteSize = maxMessageByteSize;
    }

    // Shared by both selectors' RetryDelays (and ConfigFromJson).
    public void SetRetryDelays(IEnumerable<TimeSpan> delays)
    {
        if (delays == null) throw new ArgumentException("RetryDelays cannot be null.", nameof(delays));

        var list = delays.ToList();
        if (list.Count == 0)
            throw new ArgumentException("RetryDelays needs at least one delay.", nameof(delays));

        foreach (var delay in list)
        {
            if (delay < JobMasterLimits.MinRetryDelay)
                throw new ArgumentException(
                    $"Every RetryDelays value must be at least {JobMasterLimits.MinRetryDelay} (got {delay}).",
                    nameof(delays));
        }

        RetryDelays = list;
    }

    // Shared by both selectors' InterceptRetry(delegate). Exactly one interceptor per cluster.
    public void SetRetryInterceptor(Func<JobRetryContext, JobRetryDecision> interceptor)
    {
        if (interceptor == null) throw new ArgumentException("InterceptRetry cannot be null.", nameof(interceptor));
        EnsureNoRetryInterceptor();
        RetryInterceptor = interceptor;
    }

    // Shared by both selectors' InterceptRetry<T>(). Exactly one interceptor per cluster.
    public void SetRetryInterceptorType(Type interceptorType)
    {
        EnsureNoRetryInterceptor();
        RetryInterceptorType = interceptorType;
    }

    private void EnsureNoRetryInterceptor()
    {
        if (RetryInterceptor != null || RetryInterceptorType != null)
            throw new InvalidOperationException(
                $"Cluster '{ClusterId}' already has a retry interceptor. Use either InterceptRetry(...) or InterceptRetry<T>(), once.");
    }

    // Shared by IClusterConfigSelector.DataRetentionTtl and IClusterStandaloneConfigSelector.ClusterDataRetentionTtl —
    // both selectors mutate the same ClusterDefinition, so the validation belongs here instead of being
    // duplicated in both builder classes.
    public void SetDataRetentionTtl(TimeSpan dataRetentionTtl, string? targetArchivedClusterId = null)
    {
        if (dataRetentionTtl > TimeSpan.Zero && dataRetentionTtl < JobMasterLimits.MinDataRetentionTtl)
            throw new ArgumentException(
                $"DataRetentionTtl must be at least {JobMasterLimits.MinDataRetentionTtl} " +
                $"or zero/negative for infinite retention. Use RetainDataForever() to disable purging.",
                nameof(dataRetentionTtl));
        DataRetentionTtl = dataRetentionTtl <= TimeSpan.Zero ? TimeSpan.Zero : dataRetentionTtl;
        TargetArchivedClusterId = targetArchivedClusterId;
    }

    // The retention window and its archive target are one setting: an app that sets the window also decides the target,
    // so no target means the saved one is cleared. An app that sets neither keeps what's saved.
    public string? ResolveTargetArchivedClusterId(string? savedTargetArchivedClusterId)
    {
        if (DataRetentionTtl.HasValue)
        {
            return TargetArchivedClusterId;
        }

        return TargetArchivedClusterId ?? savedTargetArchivedClusterId;
    }

    // Shared by IClusterConfigSelector.MigrateTo and IClusterStandaloneConfigSelector.ClusterMigrateTo.
    // No validation here on purpose — everything (target required, must resolve, must be Active,
    // self-reference) is checked once, at startup, in JobMasterRuntime.ValidateClusterDefinitions.
    public void MigrateTo(string targetActiveClusterId)
    {
        this.ClusterMode = JobMaster.ClusterMode.Migrating;
        TargetActiveClusterId = targetActiveClusterId;
    }

    // Shared by IClusterConfigSelector.SetAsArchived and IClusterStandaloneConfigSelector.SetAsArchived.
    // Unrelated to MigrateTo: the target is always replaced, so a null target leaves no fallback.
    public void SetAsArchived(string? targetActiveClusterId)
    {
        this.ClusterMode = JobMaster.ClusterMode.Archived;
        TargetActiveClusterId = targetActiveClusterId;
    }

    // Shared by IClusterConfigSelector.DisablePriority and IClusterStandaloneConfigSelector.DisablePriority.
    public void DisablePriority(JobPriority priority)
    {
        if (priority == JobPriority.Medium)
            throw new ArgumentException("Medium priority cannot be disabled.", nameof(priority));
        DisabledPriorities.Add(priority);
    }
}