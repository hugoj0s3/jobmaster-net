namespace JobMaster;

/// <summary>
/// Defines how a job is triggered.
/// </summary>
public enum JobTriggerSourceType
{
    /// <summary>The job runs a single time at its scheduled date and time.</summary>
    Once = 1,
    /// <summary>The job is driven by a static recurring schedule defined at application startup.</summary>
    StaticRecurring = 2,
    /// <summary>The job is driven by a dynamic recurring schedule created at runtime.</summary>
    DynamicRecurring = 3,
}

/// <summary>Extension methods for <see cref="JobTriggerSourceType"/>.</summary>
public static class JobTriggerSourceTypeExtensions
{
    /// <summary>
    /// Returns <c>true</c> if the source type is any recurring variant (Static or Dynamic).
    /// </summary>
    public static bool IsRecurringTrigger(this JobTriggerSourceType sourceType)
    {
        return sourceType == JobTriggerSourceType.StaticRecurring || sourceType == JobTriggerSourceType.DynamicRecurring;
    }
}

