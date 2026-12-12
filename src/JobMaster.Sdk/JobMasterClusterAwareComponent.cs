namespace JobMaster.Sdk;

/// <summary>Base for a component that belongs to one cluster.</summary>
public abstract class JobMasterClusterAwareComponent : IJobMasterClusterAwareComponent
{
    protected JobMasterClusterAwareComponent(IClusterConnectionConfig clusterConnConfig)
    {
        ClusterConnConfig = clusterConnConfig;
    }

    public IClusterConnectionConfig ClusterConnConfig { get; }
}
