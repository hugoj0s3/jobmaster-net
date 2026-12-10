using JobMaster.Engine.Abstractions.Ioc.Markups;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IMasterChangesSentinelService : IJobMasterClusterAwareService
{
    bool HasChangesAfter(string sentinelKey, DateTime lastUpdate, TimeSpan? allowedDiscrepancy = null);
    
    void NotifyChanges(string sentinelKey, DateTime lastUpdate);
    
    void NotifyChanges(string sentinelKey);
}