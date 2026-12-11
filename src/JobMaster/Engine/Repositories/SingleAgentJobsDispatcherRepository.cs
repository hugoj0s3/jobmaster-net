using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine.Repositories;

internal sealed class SingleAgentJobsDispatcherRepository : AgentJobsDispatcherRepository
{
    public SingleAgentJobsDispatcherRepository(
        JobMasterClusterConnectionConfig clusterConnConfig,
        string agentRepoTypeId,
        IAgentRawMessagesDispatcherRepository repository,
        IJobMasterLogger logger)
        : base(clusterConnConfig, agentRepoTypeId, repository, repository, logger)
    {
    }
}
