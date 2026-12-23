using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk.Utils.Clock;

namespace JobMaster.Engine.Services.Master;

internal class MasterDistributedLockerService : JobMasterClusterAwareComponent, IMasterDistributedLockerService
{
    private IMasterDistributedLockerRepository masterDistributedLockerRepository = null!;

    public readonly static TimeSpan MaxDurationToLock = TimeSpan.FromHours(49); // ensure it really need to be this long.
    

    public MasterDistributedLockerService(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IMasterDistributedLockerRepository masterDistributedLockerRepository) : base(clusterConnConfig)
    {
        this.masterDistributedLockerRepository = masterDistributedLockerRepository;
    }
    
    public bool IsLocked(string key)
    {
        return masterDistributedLockerRepository.IsLocked(key);
    }
    
    public string? TryLock(string key, TimeSpan leaseDuration)
    {
        if (!JobMasterStringUtils.IsValidForId(key))
        {
            throw new ArgumentException($"Invalid key format: {key}");
        }
        
        if (leaseDuration > MaxDurationToLock)
        {
            throw new ArgumentException($"Duration to lock cannot be longer than {MaxDurationToLock}");
        }
        
        var safeLeaseDuration = leaseDuration.Add(JobMasterClock.MaxClockSkewPadding);
        
        return masterDistributedLockerRepository.TryLock(key, safeLeaseDuration);
    }
    
    public bool ReleaseLock(string key, string? lockToken)
    {
        if (string.IsNullOrEmpty(lockToken))
        {
            return false;
        }

        // lockKeys.ValidateKeyFormat(key);
        return masterDistributedLockerRepository.ReleaseLock(key, lockToken!);
    }

    public bool ForceReleaseLock(string key)
    {
        return masterDistributedLockerRepository.ForceReleaseLock(key);
    }
}