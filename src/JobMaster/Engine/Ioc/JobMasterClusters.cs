using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk;
using JobMaster.Sdk.Services;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Engine.Ioc;

/// <summary><see cref="IJobMasterClusters"/> over the engine's cluster registries.</summary>
internal sealed class JobMasterClusters : IJobMasterClusters
{
    public IReadOnlyList<IClusterConnectionConfig> GetAll(bool includeNotReady = false)
    {
        var configs = includeNotReady
            ? JobMasterClusterConnectionConfig.GetAllConfigs()
            : JobMasterClusterConnectionConfig.GetReadyConfigs();
        return configs.Cast<IClusterConnectionConfig>().ToList();
    }

    public IClusterConnectionConfig? TryGet(string clusterId, bool includeNotReady = false)
    {
        return JobMasterClusterConnectionConfig.TryGet(clusterId, includeNotReady);
    }

    public string? DefaultClusterId => JobMasterClusterConnectionConfig.Default?.ClusterId;

    public TComponent? GetComponent<TComponent>(string clusterId) where TComponent : class
    {
        var config = JobMasterClusterConnectionConfig.TryGet(clusterId);
        if (config == null)
        {
            return null;
        }

        var factory = JobMasterClusterAwareComponentFactories.TryGetFactory(config.ClusterId);
        return factory?.ClusterServiceProvider.GetService<TComponent>();
    }
}
