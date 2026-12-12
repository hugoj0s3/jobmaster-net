namespace JobMaster.Sdk.Models;

/// <summary>What kind of resource a heartbeat is for.</summary>
public enum ResourceHeartbeatType
{
    Host = 1,
    AgentWorker,
    AgentConnection
}
