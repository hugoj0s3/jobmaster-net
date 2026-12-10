using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Ioc.Markups;

namespace JobMaster.Engine.Services;

internal class NullHostStatsProvider : JobMasterClusterAwareComponent, IHostStatsProvider
{
    public NullHostStatsProvider(JobMasterClusterConnectionConfig clusterConnConfig) : base(clusterConnConfig)
    {
    }

    public Task<HostStatsInfo> GetStatsAsync()
    {
        var hostStats = new HostStatsInfo()
        {
            StatisticsAt = DateTime.UtcNow,
            CpuUsagePercent = null,
            MemoryTotalBytes = null,
            MemoryUsedBytes = null,
            DiskAvailableBytes = null,
            ProcessorCount = null,
        };
        
        return Task.FromResult(hostStats);
    }
}