using JobMaster.Sdk.Models;

namespace JobMaster.Api.Models;

/// <summary>Represents an agent worker as returned by the API.</summary>
internal class ApiAgentWorker : ApiClusterBaseModel
{
    /// <summary>Unique identifier of the worker.</summary>
    public string Id { get; set; } = string.Empty;
    /// <summary>Display name of the worker.</summary>
    public string Name { get; set; } = string.Empty;
    /// <summary>Identifier of the agent connection this worker belongs to, or <c>null</c> for Coordinator workers.</summary>
    public string? AgentConnectionId { get; set; }
    /// <summary>Name of the agent connection this worker belongs to, or <c>null</c> for Coordinator workers.</summary>
    public string? AgentConnectionName { get; set; }
    /// <summary>UTC timestamp when the worker was registered.</summary>
    public DateTime CreatedAt { get; set; }
    /// <summary>Whether the worker is currently alive (sending heartbeats).</summary>
    public bool IsAlive { get; set; }
    /// <summary>UTC timestamp of the last heartbeat from this worker.</summary>
    public DateTime LastHeartbeat { get; set; }
    /// <summary>Operational mode of the worker.</summary>
    public AgentWorkerMode Mode { get; set; }
    /// <summary>Worker lane this worker is dedicated to, or <c>null</c> for the default lane.</summary>
    public string? WorkerLane { get; set; }
    /// <summary>Parallelism multiplier applied to this worker's execution capacity.</summary>
    public double ParallelismFactor { get; set; }
    /// <summary>Identifier of the host running this worker.</summary>
    public string HostId { get; set; } = string.Empty;
    /// <summary>Display name of the host running this worker.</summary>
    public string HostDisplayName { get; set; } = string.Empty;
    /// <summary>UTC timestamp when the worker began to stop (graceful or immediate), or <c>null</c> while it runs.</summary>
    public DateTime? StoppingSince { get; set; }
    /// <summary>
    /// The grace the worker's jobs get, from <see cref="StoppingSince"/>: a graceful stop's period, zero for an
    /// immediate stop (cut short when an immediate stop comes during a graceful one). <c>null</c> while it runs.
    /// </summary>
    public TimeSpan? StopGracePeriod { get; set; }
    
    internal static ApiAgentWorker FromDomain(AgentWorkerRecord model)
    {
        return new ApiAgentWorker
        {
            ClusterId = model.ClusterId,
            Id = model.Id,
            Name = model.Name,
            AgentConnectionId = model.AgentConnectionId,
            AgentConnectionName = model.GetAgentConnectionId()?.Name,
            CreatedAt = model.CreatedAt,
            IsAlive = model.IsAlive(),
            LastHeartbeat = model.LastHeartbeat,
            Mode = model.Mode.ToApi(),
            WorkerLane = model.WorkerLane,
            ParallelismFactor = model.ParallelismFactor,
            HostId = model.HostId,
            HostDisplayName = model.HostDisplayName,
            StoppingSince = model.StoppingSince,
            StopGracePeriod = model.StopGracePeriod,
        };
    }
}