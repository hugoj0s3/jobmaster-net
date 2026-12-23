using System.Collections.Concurrent;

namespace JobMaster.Sdk.Utils.Clock;

/// <summary>
/// Time as the engine and providers compare it across processes. Each process measures how far its clock is from each
/// cluster's master database (the clock skew, kept up to date by <see cref="JobMasterDbClockSkewUpdater"/>), so a time written for other processes can be
/// written in database time.
/// </summary>
public static class JobMasterClock
{
    /// <summary>Clock drift tolerated between processes.</summary>
    public static readonly TimeSpan MaxClockSkewPadding = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Added to a time written for other processes to compare against (the change sentinel): covers the save that
    /// follows the write and the measurement's own error.
    /// </summary>
    public static readonly TimeSpan MinClockSkewPadding = TimeSpan.FromSeconds(1);

    /// <summary>How often <see cref="JobMasterDbClockSkewUpdater"/> measures a cluster's clock skew while running.</summary>
    public static readonly TimeSpan ClockSkewMeasureInterval = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Up to this much is added at random to each <see cref="ClockSkewMeasureInterval"/>, so processes started together
    /// don't all read the database at the same time. Small enough that, with two measurements missed, the third still
    /// comes within <see cref="ClockSkewMaxAge"/>.
    /// </summary>
    public static readonly TimeSpan ClockSkewMeasureJitter = TimeSpan.FromSeconds(20);

    /// <summary>A measurement older than this (three missed) is no longer used: the skew counts as unknown.</summary>
    public static readonly TimeSpan ClockSkewMaxAge = TimeSpan.FromMinutes(16);

    /// <summary>
    /// A measurement whose round trip to the database took longer than this is too imprecise and is discarded. Each
    /// skew is off by at most half of it, so two processes' errors add up to at most this: half of
    /// <see cref="MinClockSkewPadding"/>, leaving the rest for the save that follows a notify.
    /// </summary>
    public static readonly TimeSpan MaxClockSkewRoundTrip = TimeSpan.FromTicks(MinClockSkewPadding.Ticks / 2);

    /// <summary>
    /// How far a process's clock may be from the master database: half of <see cref="MaxClockSkewPadding"/>, so two
    /// processes on opposite sides are still within it. Further, the runtime doesn't start, and logs an error while
    /// running (<see cref="JobMasterDbClockSkewUpdater.Validate"/>).
    /// </summary>
    public static readonly TimeSpan MaxClockSkewFromDatabase = TimeSpan.FromTicks(MaxClockSkewPadding.Ticks / 2);

    private static readonly ConcurrentDictionary<string, MeasuredClockSkew> ClockSkews =
        new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Now, minus <see cref="MaxClockSkewPadding"/>: a deadline counts as passed only once every process agrees.</summary>
    public static DateTime NowUtcWithMaxSkewTolerance() => DateTime.UtcNow.Add(-MaxClockSkewPadding);

    /// <summary>
    /// Now, plus <see cref="MaxClockSkewPadding"/>: a time every process sees as not yet passed, even one whose clock is
    /// ahead.
    /// </summary>
    public static DateTime NowUtcPlusMaxSkewTolerance() => DateTime.UtcNow.Add(MaxClockSkewPadding);

    /// <summary>
    /// Now in <paramref name="clusterId"/>'s database time (this process's clock plus the measured skew), plus
    /// <see cref="MinClockSkewPadding"/>: for a time other processes compare against (the change sentinel). The padding
    /// covers the save that follows the write and the measurement's own error. Uses this process's own time while the
    /// skew is unknown.
    /// </summary>
    public static DateTime DbNowUtcPlusMinSkewTolerance(string clusterId) =>
        DateTime.UtcNow.Add(GetDbClockSkew(clusterId)).Add(MinClockSkewPadding);

    /// <summary>
    /// Database time minus this process's time for <paramref name="clusterId"/>: positive when this process's clock is
    /// behind. <see cref="TimeSpan.Zero"/> when never measured, or when the last measurement is older than
    /// <see cref="ClockSkewMaxAge"/>.
    /// </summary>
    public static TimeSpan GetDbClockSkew(string clusterId) => TryGetDbClockSkew(clusterId) ?? TimeSpan.Zero;

    /// <summary>
    /// <paramref name="clusterId"/>'s skew, or null when never measured or when the last measurement is older than
    /// <see cref="ClockSkewMaxAge"/>.
    /// </summary>
    public static TimeSpan? TryGetDbClockSkew(string clusterId)
    {
        if (ClockSkews.TryGetValue(clusterId, out var measured) &&
            DateTime.UtcNow - measured.MeasuredAt <= ClockSkewMaxAge)
        {
            return measured.ClockSkew;
        }

        return null;
    }

    /// <summary>Records <paramref name="clusterId"/>'s skew (database time minus this process's time), measured now.</summary>
    public static void SetDbClockSkew(string clusterId, TimeSpan clockSkew)
    {
        ClockSkews[clusterId] = new MeasuredClockSkew(clockSkew, DateTime.UtcNow);
    }

    /// <summary>Forgets <paramref name="clusterId"/>'s skew: its times are this process's own again.</summary>
    public static void ClearDbClockSkew(string clusterId)
    {
        ClockSkews.TryRemove(clusterId, out _);
    }

    private sealed class MeasuredClockSkew
    {
        public MeasuredClockSkew(TimeSpan clockSkew, DateTime measuredAt)
        {
            ClockSkew = clockSkew;
            MeasuredAt = measuredAt;
        }

        public TimeSpan ClockSkew { get; }
        public DateTime MeasuredAt { get; }
    }
}
