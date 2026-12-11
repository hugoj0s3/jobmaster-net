using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Sdk;

namespace JobMaster.Configuration;

/// <summary>
/// Provider-selection contract for an agent connection target (either a standalone agent connection
/// or the transport/execution leg of a hybrid agent connection).
/// </summary>
public interface IAgentConnectionProviderSelector
{
    internal IAgentConnectionProviderSelector AgentAdditionalConnConfig(JobMasterConfigDictionary additionalConnConfig);

    internal IAgentConnectionProviderSelector AppendAdditionalConnConfigValue(JobMasterNamespaceUniqueKey namespaceKey, string key, object value);

    internal IAgentConnectionProviderSelector AgentRepoType(string repoType);

    internal IAgentConnectionProviderSelector AgentConnString(string connString);
}
