using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Models.Hosts;

namespace JobMaster.Engine.Abstractions.Models.Agents;

internal class AgentWorkerSnapshot : JobMasterBaseModel
{
    public AgentWorkerSnapshot(AgentWorkerRecord worker) : base(worker.ClusterId)
    {
        Id = worker.Id;
        Name = worker.Name;
        HostIdRecord = worker.GetHostId();
        AgentConnectionId = worker.GetAgentConnectionId();
        CreatedAt = worker.CreatedAt;
        Mode = worker.Mode.ToPublic();
        WorkerLane = worker.WorkerLane;
        ParallelismFactor = worker.ParallelismFactor;
    }
    
    public string Id { get; private set; } = string.Empty;
    public string Name { get; private  set; } = string.Empty;
    public HostIdRecord HostIdRecord { get; private set; } = null!;
    public AgentConnectionIdRecord? AgentConnectionId { get; private set; }
    public DateTime CreatedAt { get; private  set; }
    public AgentWorkerMode Mode { get; private set; } = AgentWorkerMode.Full;

    public string? WorkerLane { get; private set; }

    public double ParallelismFactor { get; private set; } = 1;
}