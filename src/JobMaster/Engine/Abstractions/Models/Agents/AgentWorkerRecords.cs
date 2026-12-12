using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Models.Agents;

/// <summary>Engine behaviour for <see cref="AgentWorkerRecord"/>.</summary>
internal static class AgentWorkerRecords
{
    public static HostId GetHostId(this AgentWorkerRecord worker) => HostId.Recover(worker.HostDisplayName, worker.HostId);

    public static AgentConnectionId? GetAgentConnectionId(this AgentWorkerRecord worker)
        => string.IsNullOrEmpty(worker.AgentConnectionId) ? null : new AgentConnectionId(worker.AgentConnectionId!);

    public static bool IsAlive(this AgentWorkerRecord worker)
        => worker.LastHeartbeat > DateTime.UtcNow - JobMasterConstants.ResourceAliveThreshold;

    public static bool IsValid(this AgentWorkerRecord worker)
        => JobMasterStringUtils.IsValidForSegment(worker.ClusterId)
           && JobMasterStringUtils.IsValidForId(worker.Name)
           && JobMasterStringUtils.IsValidForId(worker.Id);
}
