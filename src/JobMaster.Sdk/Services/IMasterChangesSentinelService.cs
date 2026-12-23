
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Utils.Clock;

namespace JobMaster.Sdk.Services;

/// <summary>
/// Tells other processes that cached data changed. The stored sentinel is in the cluster's database time
/// (<see cref="JobMasterClock.DbNowUtcPlusMinSkewTolerance"/>), so processes with different clocks compare
/// correctly.
/// </summary>
public interface IMasterChangesSentinelService : IJobMasterClusterAwareService
{
    /// <summary>
    /// Whether the sentinel changed after <paramref name="lastUpdate"/>, read from this process's clock (e.g. when a
    /// cached copy was loaded).
    /// </summary>
    bool HasChangesAfter(string sentinelKey, DateTime lastUpdate, TimeSpan? allowedDiscrepancy = null);

    /// <summary>
    /// Marks a change now in database time, plus <see cref="JobMasterClock.MinClockSkewPadding"/>.
    /// Call it before saving the change: the padding makes a process that reloads in between reload again.
    /// </summary>
    void NotifyChanges(string sentinelKey);
}
