using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine.Ioc;

internal static class ClusterServiceKeys
{
    // Key prefixes
    private const string ClusterServiceProviderPrefix = nameof(IJobMasterClusterAwareComponentFactory) + ":";
    private const string AgentJobsDispatcherPrefix = nameof(IAgentJobsDispatcherRepository) + ":";
    private const string AgentRawJobsDispatcherSavingPrefix = nameof(IAgentRawMessagesDispatcherRepository) + ":SavingPending:";
    private const string AgentRawJobsDispatcherProcessingPrefix = nameof(IAgentRawMessagesDispatcherRepository) + ":Processing:";
    private const string AgentFingerprintPrefix = nameof(IAgentFingerprintResolver);

    // Key generation methods
    public static string GetClusterServiceProviderKey(string clusterId) 
        => $"{ClusterServiceProviderPrefix}{clusterId}";

    public static string GetAgentJobsDispatcherKey(string repositoryTypeId) 
        => $"{AgentJobsDispatcherPrefix}{repositoryTypeId}";

    public static string GetAgentRawJobsDispatcherSavingKey(string repositoryTypeId) 
        => $"{AgentRawJobsDispatcherSavingPrefix}{repositoryTypeId}";

    public static string GetAgentRawJobsDispatcherProcessingKey(string repositoryTypeId) 
        => $"{AgentRawJobsDispatcherProcessingPrefix}{repositoryTypeId}";

    public static string GetFingerprintResolverKey(string repositoryTypeId) 
        => $"{AgentFingerprintPrefix}:{repositoryTypeId}";
}
