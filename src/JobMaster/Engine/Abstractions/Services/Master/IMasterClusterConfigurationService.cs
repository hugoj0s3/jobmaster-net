using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Models;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IMasterClusterConfigurationService : IJobMasterClusterAwareService
{
    ClusterConfigurationModel? Get();
    
    ClusterConfigurationModel? GetFresh();

    void Save(ClusterConfigurationModel clusterConfiguration);
    
    bool IsSaved();
}