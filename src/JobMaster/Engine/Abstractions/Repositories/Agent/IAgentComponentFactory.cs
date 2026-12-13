using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Models.Agents;

namespace JobMaster.Engine.Abstractions.Repositories.Agent;

internal interface IAgentComponentFactory : IJobMasterClusterAwareComponent
{
    IAgentJobsDispatcherRepository GetRepository(AgentConnectionIdRecord agentConnectionId);
    IAgentFingerprintResolver GetFingerprintResolver(AgentConnectionIdRecord agentConnectionId);
    
    IAgentJobsDispatcherRepository GetRepository(string agentConnectionId);
    IAgentFingerprintResolver GetFingerprintResolver(string agentConnectionId);
}
