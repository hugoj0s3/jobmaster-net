using JobMaster.Configuration;
using JobMaster.Engine.Ioc.Setup;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Engine.Abstractions.Ioc.Selectors;

internal static class ClusterConfigSelectorAdvancedFactory
{
    public static IClusterConfigSelector Create(string? clusterId, IServiceCollection serviceCollection)
        => new ClusterConfigBuilder(clusterId, serviceCollection);
}
