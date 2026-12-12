using JobMaster.RavenDB.Agents;
using JobMaster.RavenDB.Connections;
using JobMaster.RavenDB.Master;
using JobMaster.Sdk;
using Microsoft.Extensions.DependencyInjection;
using Raven.Client.Documents.Operations.Expiration;

namespace JobMaster.RavenDB;

internal sealed class RavenDbJobMasterRuntimeSetup : IProviderRuntimeSetup
{
    public Task<IList<string>> ValidateAsync(IProviderRuntimeContext context)
    {
        return Task.FromResult<IList<string>>(new List<string>());
    }

    public async Task OnBeforeStartAsync(IProviderRuntimeContext context)
    {
        var allClusters = context.Clusters
            .Where(c => c.Config.RepoType == RavenDbRepositoryConstants.RepoType)
            .ToList();

        foreach (var cluster in allClusters)
        {
            // Forces the lazy fallback-connection registration now, before allAgentConfigs is built below.
            // JobMasterRuntime.StartAsync only creates it later (after OnBeforeStartAsync already ran), so
            // without this the fallback connection's Message collection would never get its static index
            // deployed here, and PullMessagesAsync/DestroyBucketAsync would throw IndexDoesNotExistException
            // the first time a fallback bucket is actually used. Standalone needs no equivalent call --
            // ClusterConfigBuilder already registers it eagerly at config-build time.
            cluster.AddMasterFallbackAgentConnection();
        }

        var allAgentConfigs = context.Clusters
            .SelectMany(c => c.GetAgentConnections().Select(a => (Cluster: c, AgentConfig: a)))
            .Where(x => x.AgentConfig.RepoType == RavenDbRepositoryConstants.RepoType)
            .ToList();

        // The Message collection lives in each agent connection's own database (never the master's,
        // except for a fallback/standalone connection reusing the master's own connection string --
        // now guaranteed to already be in GetAllAgentConnectionConfigs() by the force-registration above).
        // Deployed unconditionally, not gated behind an opt-in like document expiration -- this only
        // reduces indexing overhead, it doesn't change any behavior a user would need to opt into.
        foreach (var (cluster, agentConfig) in allAgentConfigs)
        {
            var storeManager = cluster.Services.GetRequiredService<IRavenDbDocumentStoreManager>();
            var store = storeManager.GetOrCreateStore(agentConfig.ConnectionString, agentConfig.GetCertificate(), agentConfig.GetRequestTimeout(), agentConfig.GetPooledConnectionLifetime(), agentConfig.GetPooledConnectionIdleTimeout());
            var collectionName = agentConfig.GetCollectionPrefix() + RavenDbCollectionNames.Message;
            await RavenDbMessageIndexes.DeployAsync(store, collectionName);
        }

        // The Job collection lives in the master database -- one deployment per cluster is enough,
        // unlike Message's per-agent-connection loop above. Deployed unconditionally, same reasoning as
        // the Message index.
        foreach (var cluster in allClusters)
        {
            var clusterConfig = cluster.Config;
            var storeManager = cluster.Services.GetRequiredService<IRavenDbDocumentStoreManager>();
            var store = storeManager.GetOrCreateStore(clusterConfig.ConnectionString, clusterConfig.GetCertificate(), clusterConfig.GetRequestTimeout(), clusterConfig.GetPooledConnectionLifetime(), clusterConfig.GetPooledConnectionIdleTimeout());
            var collectionName = clusterConfig.GetCollectionPrefix() + RavenDbCollectionNames.Job;
            await RavenDbJobIndexes.DeployAsync(store, collectionName);
        }

        var expirationEnabledClusters = allClusters.Where(c => c.Config.IsDocumentExpirationEnabled()).ToList();

        foreach (var cluster in expirationEnabledClusters)
        {
            var clusterConfig = cluster.Config;
            var storeManager = cluster.Services.GetRequiredService<IRavenDbDocumentStoreManager>();
            var store = storeManager.GetOrCreateStore(clusterConfig.ConnectionString, clusterConfig.GetCertificate(), clusterConfig.GetRequestTimeout(), clusterConfig.GetPooledConnectionLifetime(), clusterConfig.GetPooledConnectionIdleTimeout());

            await store.Maintenance.SendAsync(new ConfigureExpirationOperation(new ExpirationConfiguration
            {
                Disabled = false,
                DeleteFrequencyInSec = (long)clusterConfig.GetDocumentExpirationFrequency().TotalSeconds,
            }));
        }
    }
}
