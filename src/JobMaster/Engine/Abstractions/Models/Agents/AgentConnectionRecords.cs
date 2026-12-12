using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Models.Agents;

/// <summary>Engine behaviour for <see cref="AgentConnectionRecord"/>.</summary>
internal static class AgentConnectionRecords
{
    public static AgentConnectionId GetAgentConnectionId(this AgentConnectionRecord connection) => new(connection.Id);

    public static bool IsAlive(this AgentConnectionRecord connection)
        => connection.LastHeartbeatAt > DateTime.UtcNow - JobMasterConstants.ResourceAliveThreshold;
}
