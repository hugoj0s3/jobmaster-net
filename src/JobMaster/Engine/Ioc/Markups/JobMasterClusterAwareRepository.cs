using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc.Markups;

namespace JobMaster.Engine.Ioc.Markups;

internal abstract class JobMasterClusterAwareRepository : JobMasterClusterAwareComponent, IJobMasterClusterAwareMasterRepository
{
    protected JobMasterClusterAwareRepository(JobMasterClusterConnectionConfig clusterConnectionConfig) : base(clusterConnectionConfig)
    {
    }

    public abstract string MasterRepoTypeId { get; }
}