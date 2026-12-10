using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Hosts;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IMasterHostService : IJobMasterClusterAwareService
{
    Task<HostId> RegisterNewHostAsync();
    
    Task UpdateStatsAsync(string hostId);
    
    Task DeleteHostsAsync(IList<string> hostIds);
    Task<IList<HostModel>> QueryAllAsync();
}