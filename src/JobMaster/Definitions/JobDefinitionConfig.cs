namespace JobMaster;

/// <summary>
/// Encapsulates the identity and scheduling configuration of a job definition, independent of any
/// handler type. Use with <see cref="IJobMasterSchedulerAdvanced"/> to schedule a job from a publisher
/// that only knows the definition, not the handler that will eventually process it.
/// </summary>
public class JobDefinitionConfig
{
    /// <summary>Creates the definition. Everything but <paramref name="jobDefinitionId"/> is optional.</summary>
    /// <param name="jobDefinitionId">
    /// Stable, human-readable ID identifying the job definition. Required — unlike
    /// <see cref="JobMasterDefinitionIdAttribute"/>'s optional ID, this has no
    /// type-name fallback, since a definition used for publisher/consumer separation should not
    /// depend on a type name that only the consumer even sees.
    /// </param>
    /// <param name="clusterId">Cluster the job runs on. Falls back to the default cluster.</param>
    /// <param name="priority">Execution priority. Falls back to <see cref="JobPriority.Medium"/>.</param>
    /// <param name="workerLane">Worker lane the job is routed to. Falls back to the default lane (workers without a lane).</param>
    /// <param name="timeout">Maximum execution time. Falls back to the cluster default.</param>
    /// <param name="maxNumberOfRetries">Max retries on failure; 0 or more. Falls back to the cluster default.</param>
    /// <param name="metadata">Optional key-value metadata passed to the handler.</param>
    public JobDefinitionConfig(
        string jobDefinitionId,
        string? clusterId = null,
        JobPriority? priority = null,
        string? workerLane = null,
        TimeSpan? timeout = null,
        int? maxNumberOfRetries = null,
        IWritableMetadata? metadata = null)
    {
        if (string.IsNullOrWhiteSpace(jobDefinitionId))
            throw new ArgumentException("JobDefinitionId is required.", nameof(jobDefinitionId));

        JobDefinitionId = jobDefinitionId;
        ClusterId = clusterId;
        Priority = priority;
        WorkerLane = workerLane;
        Timeout = timeout;
        MaxNumberOfRetries = maxNumberOfRetries;
        Metadata = metadata;
    }

    /// <summary>Stable, human-readable ID identifying the job definition.</summary>
    public string JobDefinitionId { get; }

    /// <summary>Routes the job to a specific cluster. Falls back to the default cluster if unset.</summary>
    public string? ClusterId { get; }

    /// <summary>Execution priority. Falls back to <see cref="JobPriority.Medium"/> if unset.</summary>
    public JobPriority? Priority { get; }

    /// <summary>Routes the job to a dedicated worker lane. Falls back to the default lane if unset.</summary>
    public string? WorkerLane { get; }

    /// <summary>Maximum execution time. Falls back to the cluster default if unset.</summary>
    public TimeSpan? Timeout { get; }

    /// <summary>Max retries on failure. Falls back to the cluster default if unset.</summary>
    public int? MaxNumberOfRetries { get; }

    /// <summary>Optional key-value metadata passed to the handler.</summary>
    public IWritableMetadata? Metadata { get; }
}
