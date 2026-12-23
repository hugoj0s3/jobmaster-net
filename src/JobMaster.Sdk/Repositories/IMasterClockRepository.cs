using JobMaster.Sdk.Utils.Clock;

namespace JobMaster.Sdk.Repositories;

/// <summary>
/// Reads the master database's current time, so every process of a cluster can compare times on one clock
/// (<see cref="JobMasterClock"/>). Optional: without it, a process uses its own clock.
/// </summary>
public interface IMasterClockRepository
{
    /// <summary>The database server's current time, in UTC (<see cref="DateTimeKind.Utc"/>).</summary>
    Task<DateTime> GetUtcNowAsync();
}
