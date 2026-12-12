using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

/// <summary>
/// The agent connections registered on master. Every <c>agentConnectionId</c> is the full id, which already includes
/// the cluster id.
/// </summary>
public interface IMasterAgentConnectionService : IJobMasterClusterAwareService
{
    Task<AgentConnectionRecord> SaveConnectionAsync(
        string agentConnectionId,
        string repositoryTypeId,
        string fingerprint,
        bool protectChanges);

    Task<IList<AgentConnectionRecord>> QueryAllAsync(bool useCache = true);

    Task<bool> SafeDeleteConnectionAsync(string agentConnectionId);

    Task<bool> HasBucketsAsync(string agentConnectionId);

    Task<AgentConnectionRecord?> GetConnectionAsync(string agentConnectionId, bool useCache = true);
}
