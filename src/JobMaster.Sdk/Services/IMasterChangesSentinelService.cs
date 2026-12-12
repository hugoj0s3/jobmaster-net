
namespace JobMaster.Sdk.Services;

public interface IMasterChangesSentinelService : IJobMasterClusterAwareService
{
    bool HasChangesAfter(string sentinelKey, DateTime lastUpdate, TimeSpan? allowedDiscrepancy = null);
    
    void NotifyChanges(string sentinelKey, DateTime lastUpdate);
    
    void NotifyChanges(string sentinelKey);
}