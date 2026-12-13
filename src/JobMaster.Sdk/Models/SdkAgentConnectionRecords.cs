using JobMaster.Sdk;

namespace JobMaster.Sdk.Models;

/// <summary>Checks for an <see cref="AgentConnectionRecord"/>.</summary>
public static class SdkAgentConnectionRecords
{
    public static bool IsAlive(this AgentConnectionRecord connection)
        => connection.LastHeartbeatAt > DateTime.UtcNow - JobMasterConstants.ResourceAliveThreshold;

    public static AgentConnectionIdRecord GetAgentConnectionId(this AgentConnectionRecord connection) => new(connection.Id);
}
