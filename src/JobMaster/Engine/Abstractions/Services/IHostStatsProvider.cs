using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Models.Hosts;

namespace JobMaster.Engine.Abstractions.Services;

internal interface IHostStatsProvider : IJobMasterClusterAwareService
{
    Task<HostStatsInfo> GetStatsAsync();
}