using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine.Repositories;

internal sealed class HybridJobsDispatcherRepository : AgentJobsDispatcherRepository
{
    public HybridJobsDispatcherRepository(
        JobMasterClusterConnectionConfig clusterConnConfig,
        string agentRepoTypeId,
        IAgentRawMessagesDispatcherRepository savePendingRepository,
        IAgentRawMessagesDispatcherRepository processingRepository,
        IJobMasterLogger logger)
        : base(clusterConnConfig, agentRepoTypeId, savePendingRepository, processingRepository, logger)
    {
    }
}
