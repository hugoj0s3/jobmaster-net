namespace JobMaster.Sdk.Models;

/// <summary>
/// A job as a storage provider persists it: plain data, no behaviour.
/// <see cref="MsgData"/> and <see cref="Metadata"/> are already serialized (JSON).
/// </summary>
public class JobRecord
{
    public JobRecord() { }

    public JobRecord(string clusterId)
    {
        ClusterId = clusterId;
    }

    public string ClusterId { get; set; } = string.Empty;
    public Guid Id { get; set; }
    public string JobDefinitionId { get; set; } = string.Empty;
    public JobRecordTriggerSourceType TriggerSourceType { get; set; }
    public Guid? SourceId { get; set; }
    public string? BucketId { get; set; }

    /// <summary>The agent connection id value (<c>clusterId:name</c>).</summary>
    public string? AgentConnectionId { get; set; }

    public string? AgentWorkerId { get; set; }
    public JobRecordPriority Priority { get; set; }
    public DateTime ScheduledAt { get; set; }
    public DateTime? NextPlanExecutionAt { get; set; }
    public string MsgData { get; set; } = "{}";
    public string? Metadata { get; set; }
    public JobRecordStatus Status { get; set; }
    public int NumberOfFailures { get; set; }
    public TimeSpan Timeout { get; set; }
    public int MaxNumberOfRetries { get; set; }
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public Guid? PartitionLockId { get; set; }
    public DateTime? PartitionLockExpiresAt { get; set; }
    public DateTime? ProcessDeadline { get; set; }
    public DateTime? ProcessStartedAt { get; set; }
    public DateTime? FinalizedAt { get; set; }
    public string? WorkerLane { get; set; }

    /// <summary>Optimistic-concurrency token. Providers set the new value on every write.</summary>
    public string? Version { get; set; }

    /// <summary>The host id value (<c>clusterId:hostName:instanceId</c>).</summary>
    public string? HostId { get; set; }

    /// <summary>The host's display name, stored next to <see cref="HostId"/>.</summary>
    public string? HostDisplayName { get; set; }
}
