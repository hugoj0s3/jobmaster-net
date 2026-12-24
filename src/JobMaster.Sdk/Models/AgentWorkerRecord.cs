namespace JobMaster.Sdk.Models;

/// <summary>
/// A worker registered on master. Saved as it is in a generic record entry: renaming or retyping a property changes
/// what is stored.
/// </summary>
public class AgentWorkerRecord : IJobMasterCloneable<AgentWorkerRecord>
{
    public string ClusterId { get; set; } = string.Empty;
    public string Id { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public string HostId { get; set; } = string.Empty;
    public string HostDisplayName { get; set; } = string.Empty;

    /// <summary>The agent connection the worker runs on, or <see langword="null"/> for a coordinator-only worker.</summary>
    public string? AgentConnectionId { get; set; }

    public DateTime CreatedAt { get; set; }

    /// <summary>The last heartbeat, or <see cref="CreatedAt"/> when none was sent after it. Filled in on every read.</summary>
    [GenericRecordIgnore]
    public DateTime LastHeartbeat { get; set; }

    public AgentWorkerRecordMode Mode { get; set; } = AgentWorkerRecordMode.Full;
    public string? WorkerLane { get; set; }
    public double ParallelismFactor { get; set; } = 1;

    public AgentWorkerRecord Clone() => RecordCloneMapper.Clone(this);
}

/// <summary>What a worker does. Same values as JobMaster's public <c>AgentWorkerMode</c>.</summary>
public enum AgentWorkerRecordMode
{
    Full = 1,
    Execution = 2,
    Drain = 3,
    Coordinator = 4,
}
