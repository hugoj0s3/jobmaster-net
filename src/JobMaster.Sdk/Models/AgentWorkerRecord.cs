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

    /// <summary>
    /// When the worker began to stop (graceful or immediate, whatever asked: a signal, the app shutting down, a failed
    /// runner); <see langword="null"/> while it runs. Set by the worker itself. A stopping worker gets no lost buckets.
    /// </summary>
    public DateTime? StoppingSince { get; set; }

    /// <summary>
    /// The grace the worker's jobs get, from <see cref="StoppingSince"/>: a graceful stop's period, zero for an immediate
    /// stop. An immediate stop during a graceful one cuts it to the time the immediate stop began.
    /// <see langword="null"/> while it runs.
    /// </summary>
    public TimeSpan? StopGracePeriod { get; set; }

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
