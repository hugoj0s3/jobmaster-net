using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Models.Agents;

namespace JobMaster.Engine.Abstractions.Repositories.Agent;

internal interface IAgentComponentFactory : IJobMasterClusterAwareComponent
{
    IAgentJobsDispatcherRepository GetRepository(AgentConnectionId agentConnectionId);
    IAgentFingerprintResolver GetFingerprintResolver(AgentConnectionId agentConnectionId);
    
    IAgentJobsDispatcherRepository GetRepository(string agentConnectionId);
    IAgentFingerprintResolver GetFingerprintResolver(string agentConnectionId);
}