namespace JobMaster.Sdk.Utils;

/// <summary>Time as the engine and providers compare it across processes.</summary>
public static class JobMasterClock
{
    /// <summary>Clock drift tolerated between processes.</summary>
    public static readonly TimeSpan ClockSkewPadding = TimeSpan.FromSeconds(15);

    /// <summary>Now, minus <see cref="ClockSkewPadding"/>: a deadline counts as passed only once every process agrees.</summary>
    public static DateTime NowUtcWithSkewTolerance() => DateTime.UtcNow.Add(-ClockSkewPadding);
}
