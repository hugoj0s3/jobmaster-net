using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Ioc.Definitions;
using JobMaster.Sdk;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Engine.Background;

/// <summary>Runs a provider's <see cref="IProviderRuntimeSetup"/> as one of the engine's runtime setups.</summary>
internal sealed class ProviderRuntimeSetupAdapter<TSetup> : IJobMasterRuntimeSetup
    where TSetup : class, IProviderRuntimeSetup
{
    private readonly TSetup setup;

    public ProviderRuntimeSetupAdapter(IServiceProvider serviceProvider)
    {
        setup = ActivatorUtilities.CreateInstance<TSetup>(serviceProvider);
    }

    public Task<IList<string>> ValidateAsync(IServiceProvider mainServiceProvider)
        => setup.ValidateAsync(ProviderRuntimeContext.Create(mainServiceProvider));

    public Task OnBeforeStartAsync(IServiceProvider mainServiceProvider)
        => setup.OnBeforeStartAsync(ProviderRuntimeContext.Create(mainServiceProvider));
}

internal sealed class ProviderRuntimeContext : IProviderRuntimeContext
{
    private ProviderRuntimeContext(IServiceProvider mainServices, IReadOnlyList<IProviderRuntimeCluster> clusters)
    {
        MainServices = mainServices;
        Clusters = clusters;
    }

    public IServiceProvider MainServices { get; }
    public IReadOnlyList<IProviderRuntimeCluster> Clusters { get; }

    public static ProviderRuntimeContext Create(IServiceProvider mainServices)
    {
        var clusters = JobMasterClusterConnectionConfig.GetAllConfigs()
            .Select(c => (IProviderRuntimeCluster)new ProviderRuntimeCluster(c))
            .ToList();
        return new ProviderRuntimeContext(mainServices, clusters);
    }

    private sealed class ProviderRuntimeCluster : IProviderRuntimeCluster
    {
        private readonly JobMasterClusterConnectionConfig config;

        public ProviderRuntimeCluster(JobMasterClusterConnectionConfig config)
        {
            this.config = config;
        }

        public IClusterConnectionConfig Config => config;

        public IServiceProvider Services => JobMasterClusterAwareComponentFactories.GetFactory(config.ClusterId).ClusterServiceProvider;

        public IReadOnlyList<IProviderConnectionConfig> GetAgentConnections()
            => config.GetAllAgentProviderConfigs().Cast<IProviderConnectionConfig>().ToList();

        public IReadOnlyList<IAgentConnectionConfig> GetAgentConnectionConfigs()
            => config.GetAllAgentConnectionConfigs().Cast<IAgentConnectionConfig>().ToList();

        public TimeSpan TransientThreshold
            => BootstrapBlueprintDefinitions.Clusters.FirstOrDefault(c => c.ClusterId == config.ClusterId)?.TransientThreshold
               ?? JobMasterDefaults.TransientThreshold;

        public void AddMasterFallbackAgentConnection()
            => config.TryGetAgentConnectionConfig(JobMasterConstants.MasterFallbackAgentConnName);
    }
}
