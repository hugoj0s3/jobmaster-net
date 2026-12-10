using JobMaster.Engine.Abstractions.Ioc.Markups;

namespace JobMaster.Engine.Abstractions.Repositories.Master;

internal interface IMasterDistributedLockerRepository  : IJobMasterClusterAwareMasterRepository
{
    string? TryLock(string key, TimeSpan leaseDuration);
    bool ReleaseLock(string key, string lockToken);
    bool IsLocked(string key);
    bool ForceReleaseLock(string key);
}