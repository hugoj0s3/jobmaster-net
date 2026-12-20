namespace JobMaster;

/// <summary>
/// Distinguishes how a recurring schedule's recurrence expression is managed.
/// </summary>
public enum RecurringScheduleType
{
    /// <summary>
    /// The schedule is declared in code, with an <see cref="JobMaster.IStaticRecurringSchedulesProfile"/> or a
    /// <see cref="RecurringScheduleAttribute"/>, and registered at startup.
    /// </summary>
    Static = 2,
    /// <summary>The schedule is created and managed at runtime through the scheduler API.</summary>
    Dynamic = 3,
}
