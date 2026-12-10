using JobMaster.Engine.Abstractions.Ioc;

namespace JobMaster.Engine.Abstractions;

internal static class JobMasterClusterAwareComponentFactories
{
    private static readonly object StaticLock = new();
    // Case-insensitive, like JobMasterClusterConnectionConfig.TryGet: cluster ids are matched ignoring case everywhere.
    private static IDictionary<string, IJobMasterClusterAwareComponentFactory> factories =
        new Dictionary<string, IJobMasterClusterAwareComponentFactory>(StringComparer.OrdinalIgnoreCase);
    
    public static IJobMasterClusterAwareComponentFactory GetFactory(string clusterId)
    {
        if (!factories.TryGetValue(clusterId, out var factory))
        {
            throw new KeyNotFoundException($"Cluster component factory not found for cluster ID: {clusterId}");
        }
        return factory;
    }

    public static IJobMasterClusterAwareComponentFactory? TryGetFactory(string clusterId)
    {
        return factories.TryGetValue(clusterId, out var factory) ? factory : null;
    }
    
    public static void AddFactory(string clusterId, IJobMasterClusterAwareComponentFactory factory)
    {
        lock (StaticLock)
        {
            factories[clusterId] = factory;
        }
        
    }
}