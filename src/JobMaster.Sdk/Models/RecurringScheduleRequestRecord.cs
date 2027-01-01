namespace JobMaster.Sdk.Models;

/// <summary>
/// A dynamic recurring schedule to create with <c>IJobMasterSchedulerClusterAware.ScheduleRecurringAsync</c>, on that
/// service's cluster. The schedule is saved with exactly these values. A <c>null</c> priority, timeout, retries or lane
/// is saved as <c>null</c>: each run then takes the handler's value, else the cluster's (or the default lane).
/// </summary>
public sealed class RecurringScheduleRequestRecord
{
    /// <summary>The job definition (handler) ID. Any ID is accepted: no handler needs to exist yet.</summary>
    public string JobDefinitionId { get; set; } = string.Empty;

    /// <summary>The recurrence type, such as <c>NaturalCron</c>, <c>TimeSpanInterval</c> or <c>NCrontab</c>.</summary>
    public string ExpressionTypeId { get; set; } = string.Empty;

    /// <summary>The recurrence, in the format of <see cref="ExpressionTypeId"/>.</summary>
    public string Expression { get; set; } = string.Empty;

    /// <summary><c>null</c>: the handler's at each run, else Medium.</summary>
    public JobRecordPriority? Priority { get; set; }

    /// <summary>More than zero. <c>null</c>: the handler's at each run, else the cluster's.</summary>
    public TimeSpan? Timeout { get; set; }

    /// <summary>0 or more. <c>null</c>: the handler's at each run, else the cluster's.</summary>
    public int? MaxNumberOfRetries { get; set; }

    /// <summary><c>null</c>: the handler's lane at each run, else the default lane (workers without a lane).</summary>
    public string? WorkerLane { get; set; }

    /// <summary>UTC. Runs only after this time; <c>null</c> for from now.</summary>
    public DateTime? StartAfter { get; set; }

    /// <summary>UTC. Runs only before this time, which must be after <see cref="StartAfter"/>; <c>null</c> for no end.</summary>
    public DateTime? EndBefore { get; set; }

    /// <summary>The message data each run's handler reads; <c>null</c> for none.</summary>
    public IDictionary<string, object?>? MsgData { get; set; }

    /// <summary>The schedule's metadata, given to each run; <c>null</c> for none.</summary>
    public IDictionary<string, object?>? Metadata { get; set; }
}
