using System.Collections.Concurrent;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Ioc;
using JobMaster.Sdk;

namespace JobMaster.Engine.Repositories;

internal class AgentComponentFactory : JobMasterClusterAwareComponent, IAgentComponentFactory
{
    private readonly ConcurrentDictionary<string, IAgentJobsDispatcherRepository> repositoriesByAgentConnectionId = new();
    private readonly ConcurrentDictionary<string, IAgentFingerprintResolver> fingerprintResolversByAgentConnectionId = new();
    private IJobMasterClusterAwareComponentFactory AwareComponentFactory => JobMasterClusterAwareComponentFactories.GetFactory(this.ClusterConnConfig.ClusterId);

    public AgentComponentFactory(JobMasterClusterConnectionConfig clusterConnectionConfig) : base(clusterConnectionConfig)
    {
    }
    
    public IAgentJobsDispatcherRepository GetRepository(AgentConnectionIdRecord agentConnectionId)
    {
        if (!agentConnectionId.IsValid())
        {
            throw new Exception($"Agent connection {agentConnectionId} is not active");
        }
        
        return GetRepository(agentConnectionId.IdValue);
    }

    public IAgentFingerprintResolver GetFingerprintResolver(AgentConnectionIdRecord agentConnectionId)
    {
        var connectionId = agentConnectionId.IdValue;
        return GetFingerprintResolver(connectionId);
    }

    public IAgentFingerprintResolver GetFingerprintResolver(string connectionId)
    {
        if (fingerprintResolversByAgentConnectionId.TryGetValue(connectionId, out var fingerprintResolver))
        {
            return fingerprintResolver;
        }

        var config = GetAgentConnectionConfig(connectionId);
        if (config == null)
        {
            throw new Exception($"Connection string for agent {connectionId} not found");
        }

        return fingerprintResolversByAgentConnectionId.GetOrAdd(connectionId, _ =>
        {
            var repo = AwareComponentFactory.GetFingerprintResolver(config.RepoType);
            repo.Initialize(config);
            return repo;
        });
    }

    public IAgentJobsDispatcherRepository GetRepository(string agentConnectionId)
    {
         if (repositoriesByAgentConnectionId.TryGetValue(agentConnectionId, out var repository))
         {
             return repository;
         }

         var agentCnnConfig = GetAgentConnectionConfig(agentConnectionId);
         if (agentCnnConfig == null)
         {
             throw new Exception($"Connection string for agent {agentConnectionId} not found");
         }

         return repositoriesByAgentConnectionId.GetOrAdd(agentConnectionId, _ =>
         {
             var repo = AwareComponentFactory.GetRepositoryDispatcher(agentCnnConfig.RepoType);
             repo.Initialize(agentCnnConfig);
             return repo;
         });
    }

    private JobMasterAgentConnectionConfig? GetAgentConnectionConfig(string agentConnectionId)
    {
        var agentCnnConfig = JobMasterClusterConnectionConfig
            .TryGet(this.ClusterConnConfig.ClusterId, includeNotReady: true)?
            .TryGetAgentConnectionConfig(agentConnectionId);
        
        return agentCnnConfig;
    }
}