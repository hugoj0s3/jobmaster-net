namespace JobMaster.Sdk.Utils;

/// <summary>Time as the engine and providers compare it across processes.</summary>
public static class JobMasterClock
{
    /// <summary>Clock drift tolerated between processes.</summary>
    public static readonly TimeSpan MaxClockSkewPadding = TimeSpan.FromSeconds(15);
    
    public static readonly TimeSpan MinClockSkewPadding = TimeSpan.FromSeconds(1);
    public static TimeSpan CurrentClockSkewPadding { get; private set; } = MaxClockSkewPadding;

    public static void UpdateCurrentClockSkewPadding(TimeSpan clockSkew)
    {
        if (clockSkew < MinClockSkewPadding) 
        {
            CurrentClockSkewPadding = MinClockSkewPadding;
        }
        
        else if (clockSkew > MaxClockSkewPadding)
        {
            CurrentClockSkewPadding = MaxClockSkewPadding;
        }
        else
        {
            CurrentClockSkewPadding = clockSkew;
        }
    }

    /// <summary>Now, minus <see cref="MaxClockSkewPadding"/>: a deadline counts as passed only once every process agrees.</summary>
    public static DateTime NowUtcWithMaxSkewTolerance() => DateTime.UtcNow.Add(-MaxClockSkewPadding);

    /// <summary>
    /// Now, plus <see cref="MaxClockSkewPadding"/>: a time every process sees as not yet passed, even one whose clock is
    /// ahead.
    /// </summary>
    public static DateTime NowUtcPlusMaxSkewTolerance() => DateTime.UtcNow.Add(MaxClockSkewPadding);
}
