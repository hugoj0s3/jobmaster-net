using JobMaster.RavenDB.Agents;
using JobMaster.RavenDB.Connections;
using JobMaster.RavenDB.Master;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Repositories;
using Microsoft.Extensions.DependencyInjection;
using Raven.Client.Documents.Operations.Expiration;
using JobMasterConstants = JobMaster.Engine.Abstractions.JobMasterConstants;

namespace JobMaster.RavenDB;

internal sealed class RavenDbJobMasterRuntimeSetup : IJobMasterRuntimeSetup
{
    public Task<IList<string>> ValidateAsync(IServiceProvider mainServiceProvider)
    {
        return Task.FromResult<IList<string>>(new List<string>());
    }

    public async Task OnBeforeStartAsync(IServiceProvider mainServiceProvider)
    {
        OperationThrottlerSettingsTemplateFactory.RegisterForMaster(
            RavenDbRepositoryConstants.RepositoryTypeId,
            maxBatchSize: 250,
            throttlerSettingsTemplate: new OperationThrottlerSettingsTemplate(5, 5000));

        OperationThrottlerSettingsTemplateFactory.RegisterForAgent(
            RavenDbRepositoryConstants.RepositoryTypeId,
            maxBatchSize: 250,
            internalThrottlerSettingsTemplate: new OperationThrottlerSettingsTemplate(5, 2500),
            schedulingThrottlerSettingsTemplate: new OperationThrottlerSettingsTemplate(200, 2500));

        var allClusterConfigs = JobMasterClusterConnectionConfig.GetAllConfigs()
            .Where(c => c.RepositoryTypeId == RavenDbRepositoryConstants.RepositoryTypeId)
            .ToList();

        foreach (var clusterConfig in allClusterConfigs)
        {
            // Forces the lazy fallback-connection registration now, before allAgentConfigs is built below.
            // JobMasterRuntime.StartAsync only creates it later (after OnBeforeStartAsync already ran), so
            // without this the fallback connection's Message collection would never get its static index
            // deployed here, and PullMessagesAsync/DestroyBucketAsync would throw IndexDoesNotExistException
            // the first time a fallback bucket is actually used. Standalone needs no equivalent call --
            // ClusterConfigBuilder already registers it eagerly at config-build time.
            clusterConfig.TryGetAgentConnectionConfig(JobMasterConstants.MasterFallbackAgentConnName);
        }

        var allAgentConfigs = JobMasterClusterConnectionConfig.GetAllConfigs()
            .SelectMany(c => c.GetAllAgentProviderConfigs().Select(a => (ClusterConfig: c, AgentConfig: a)))
            .Where(x => x.AgentConfig.RepositoryTypeId == RavenDbRepositoryConstants.RepositoryTypeId)
            .ToList();

        // The Message collection lives in each agent connection's own database (never the master's,
        // except for a fallback/standalone connection reusing the master's own connection string --
        // now guaranteed to already be in GetAllAgentConnectionConfigs() by the force-registration above).
        // Deployed unconditionally, not gated behind an opt-in like document expiration -- this only
        // reduces indexing overhead, it doesn't change any behavior a user would need to opt into.
        foreach (var (clusterConfig, agentConfig) in allAgentConfigs)
        {
            var factory = JobMasterClusterAwareComponentFactories.GetFactory(clusterConfig.ClusterId);
            var storeManager = factory.ClusterServiceProvider.GetRequiredService<IRavenDbDocumentStoreManager>();
            var store = storeManager.GetOrCreateStore(agentConfig.ConnectionString, agentConfig.GetCertificate(), agentConfig.GetRequestTimeout(), agentConfig.GetPooledConnectionLifetime(), agentConfig.GetPooledConnectionIdleTimeout());
            var collectionName = agentConfig.GetCollectionPrefix() + RavenDbCollectionNames.Message;
            await RavenDbMessageIndexes.DeployAsync(store, collectionName);
        }

        // The Job collection lives in the master database -- one deployment per cluster is enough,
        // unlike Message's per-agent-connection loop above. Deployed unconditionally, same reasoning as
        // the Message index.
        foreach (var clusterConfig in allClusterConfigs)
        {
            var factory = JobMasterClusterAwareComponentFactories.GetFactory(clusterConfig.ClusterId);
            var storeManager = factory.ClusterServiceProvider.GetRequiredService<IRavenDbDocumentStoreManager>();
            var store = storeManager.GetOrCreateStore(clusterConfig.ConnectionString, clusterConfig.GetCertificate(), clusterConfig.GetRequestTimeout(), clusterConfig.GetPooledConnectionLifetime(), clusterConfig.GetPooledConnectionIdleTimeout());
            var collectionName = clusterConfig.GetCollectionPrefix() + RavenDbCollectionNames.Job;
            await RavenDbJobIndexes.DeployAsync(store, collectionName);
        }

        var expirationEnabledClusterConfigs = allClusterConfigs.Where(c => c.IsDocumentExpirationEnabled()).ToList();

        foreach (var clusterConfig in expirationEnabledClusterConfigs)
        {
            var factory = JobMasterClusterAwareComponentFactories.GetFactory(clusterConfig.ClusterId);
            var storeManager = factory.ClusterServiceProvider.GetRequiredService<IRavenDbDocumentStoreManager>();
            var store = storeManager.GetOrCreateStore(clusterConfig.ConnectionString, clusterConfig.GetCertificate(), clusterConfig.GetRequestTimeout(), clusterConfig.GetPooledConnectionLifetime(), clusterConfig.GetPooledConnectionIdleTimeout());

            await store.Maintenance.SendAsync(new ConfigureExpirationOperation(new ExpirationConfiguration
            {
                Disabled = false,
                DeleteFrequencyInSec = (long)clusterConfig.GetDocumentExpirationFrequency().TotalSeconds,
            }));
        }
    }
}
