using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc.Markups;

namespace JobMaster.Engine.Ioc.Markups;

internal abstract class JobMasterClusterAwareComponent : IJobMasterClusterAwareComponent
{
    public JobMasterClusterConnectionConfig ClusterConnConfig { get; }

    public JobMasterClusterAwareComponent(JobMasterClusterConnectionConfig clusterConnConfig)
    {
        this.ClusterConnConfig = clusterConnConfig;
    }
}