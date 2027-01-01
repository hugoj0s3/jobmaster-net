namespace JobMaster.Sdk.Models;

/// <summary>
/// A one-time job to schedule with <c>IJobMasterSchedulerClusterAware.ScheduleJobAsync</c>, on that service's cluster.
/// Nothing falls back to the handler's or the cluster's values: the job gets exactly these.
/// </summary>
public sealed class JobScheduleRequestRecord
{
    /// <summary>The job definition (handler) ID. Any ID is accepted: no handler needs to exist yet.</summary>
    public string JobDefinitionId { get; set; } = string.Empty;

    /// <summary>When the job runs, in UTC. A time in the past runs it as soon as possible.</summary>
    public DateTime ScheduledAt { get; set; }

    public JobRecordPriority Priority { get; set; }

    /// <summary>More than zero.</summary>
    public TimeSpan Timeout { get; set; }

    /// <summary>0 or more.</summary>
    public int MaxNumberOfRetries { get; set; }

    /// <summary>The worker lane; <c>null</c> for the default lane (workers without a lane).</summary>
    public string? WorkerLane { get; set; }

    /// <summary>The message data the handler reads; <c>null</c> for none.</summary>
    public IDictionary<string, object?>? MsgData { get; set; }

    /// <summary>The job's metadata; <c>null</c> for none.</summary>
    public IDictionary<string, object?>? Metadata { get; set; }
}
