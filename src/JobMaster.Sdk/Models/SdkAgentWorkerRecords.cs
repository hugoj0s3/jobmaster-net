using JobMaster.Sdk.Utils;
using JobMaster.Sdk;

namespace JobMaster.Sdk.Models;

/// <summary>Checks for an <see cref="AgentWorkerRecord"/>.</summary>
public static class SdkAgentWorkerRecords
{
    public static bool IsAlive(this AgentWorkerRecord worker)
        => worker.LastHeartbeat > DateTime.UtcNow - JobMasterConstants.ResourceAliveThreshold;

    public static bool IsValid(this AgentWorkerRecord worker)
        => JobMasterStringUtils.IsValidForSegment(worker.ClusterId)
           && JobMasterStringUtils.IsValidForId(worker.Name)
           && JobMasterStringUtils.IsValidForId(worker.Id);

    public static HostIdRecord GetHostId(this AgentWorkerRecord worker) => HostIdRecord.Recover(worker.HostDisplayName, worker.HostId);

    public static AgentConnectionIdRecord? GetAgentConnectionId(this AgentWorkerRecord worker)
        => string.IsNullOrEmpty(worker.AgentConnectionId) ? null : new AgentConnectionIdRecord(worker.AgentConnectionId!);
}
