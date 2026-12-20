using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Models.Agents;

/// <summary>
/// The engine side of an <see cref="AgentConnectionIdRecord"/>: whether its cluster is configured and ready.
/// </summary>
internal static class AgentConnectionIdRecords
{
    public static bool IsValid(this AgentConnectionIdRecord agentConnectionId)
    {
        var clusterConnection = JobMasterClusterConnectionConfig.TryGet(agentConnectionId.ClusterId);
        return clusterConnection != null && clusterConnection.IsReady;
    }

    public static bool IsNotNullAndValid(this AgentConnectionIdRecord? agentConnectionId)
    {
        return agentConnectionId != null && agentConnectionId.IsValid();
    }
}
