using JobMaster.Engine.Abstractions.Config;

namespace JobMaster.Engine.Ioc.Markups;

internal abstract class JobMasterClusterAwareRepository : JobMasterClusterAwareComponent
{
    protected JobMasterClusterAwareRepository(JobMasterClusterConnectionConfig clusterConnectionConfig) : base(clusterConnectionConfig)
    {
    }

    public abstract string MasterRepoTypeId { get; }
}