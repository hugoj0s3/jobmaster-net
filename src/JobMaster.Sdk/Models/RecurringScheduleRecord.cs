namespace JobMaster.Sdk.Models;

/// <summary>A recurring schedule as stored by the master repository and carried by the agent queues.</summary>
public class RecurringScheduleRecord
{
    public RecurringScheduleRecord()
    {
    }

    public RecurringScheduleRecord(string clusterId)
    {
        ClusterId = clusterId;
    }

    public string ClusterId { get; set; } = string.Empty;
    public Guid Id { get; set; }
    public string Expression { get; set; } = string.Empty;
    public string ExpressionTypeId { get; set; } = "Never-Recurs";
    public string JobDefinitionId { get; set; } = string.Empty;
    public string? StaticDefinitionId { get; set; }
    public string? ProfileId { get; set; }
    public RecurringScheduleRecordStatus Status { get; set; }
    public RecurringScheduleRecordType RecurringScheduleType { get; set; }
    public DateTime? TerminatedAt { get; set; }

    /// <summary>Message data as JSON (<see cref="Serialization.StorageJson"/> format); store it as-is.</summary>
    public string MsgData { get; set; } = "{}";

    /// <summary>Metadata as JSON (<see cref="Serialization.StorageJson"/> format); store it as-is.</summary>
    public string? Metadata { get; set; }

    public JobRecordPriority? Priority { get; set; }
    public int? MaxNumberOfRetries { get; set; }
    public TimeSpan? Timeout { get; set; }
    public string? BucketId { get; set; }
    public string? AgentConnectionId { get; set; }
    public string? AgentWorkerId { get; set; }
    public Guid? PartitionLockId { get; set; }
    public string? HostId { get; set; }
    public string? HostDisplayName { get; set; }
    public DateTime? PartitionLockExpiresAt { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTime? StartAfter { get; set; }
    public DateTime? EndBefore { get; set; }
    public DateTime? LastPlanCoverageUntil { get; set; }
    public DateTime? LastExecutedPlan { get; set; }
    public bool? HasFailedOnLastPlanExecution { get; set; }
    public bool? IsJobCancellationPending { get; set; }
    public DateTime? StaticDefinitionLastEnsured { get; set; }
    public string? WorkerLane { get; set; }

    /// <summary>Optimistic concurrency token; providers set the new value on every write.</summary>
    public string? Version { get; set; }
}

public enum RecurringScheduleRecordStatus
{
    PendingSave = 1,
    Active = 2,
    Canceled = 3,
    Inactive = 4,
    Completed = 5,
}

public enum RecurringScheduleRecordType
{
    Static = 2,
    Dynamic = 3,
}
