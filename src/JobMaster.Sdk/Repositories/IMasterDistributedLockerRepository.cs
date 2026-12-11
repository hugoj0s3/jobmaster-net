namespace JobMaster.Sdk.Repositories;

/// <summary>Lease-based named locks shared by every host of one cluster.</summary>
public interface IMasterDistributedLockerRepository
{
    /// <summary>Takes the lock when it's free or its lease has expired. Returns the lock token, or <c>null</c> when it's held.</summary>
    string? TryLock(string key, TimeSpan leaseDuration);

    /// <summary>Releases the lock if <paramref name="lockToken"/> still owns it.</summary>
    bool ReleaseLock(string key, string lockToken);

    bool IsLocked(string key);

    /// <summary>Releases the lock whoever holds it.</summary>
    bool ForceReleaseLock(string key);
}
