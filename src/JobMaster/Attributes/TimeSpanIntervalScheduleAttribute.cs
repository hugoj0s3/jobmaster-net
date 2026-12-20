using JobMaster.RecurrenceExpressions.TimeSpanInterval;

namespace JobMaster;

/// <summary>
/// Declares a static recurring schedule using a fixed <see cref="TimeSpan"/> interval expression
/// (e.g. <c>"00:06:00"</c>) directly on the job handler class. See <see cref="RecurringScheduleAttribute"/>.
/// </summary>
public sealed class TimeSpanIntervalScheduleAttribute : RecurringScheduleAttribute
{
    /// <summary>Initializes the attribute with the interval as text.</summary>
    /// <param name="expression">The interval as a <see cref="TimeSpan"/> string, e.g. <c>"00:06:00"</c>.</param>
    public TimeSpanIntervalScheduleAttribute(string expression) : base(expression)
    {
    }

    /// <summary>
    /// Declares the interval in parts, like <c>new TimeSpan(hours, minutes, seconds)</c>:
    /// <c>[TimeSpanIntervalSchedule(0, 6, 0)]</c> runs every 6 minutes. An attribute can't take a
    /// <see cref="TimeSpan"/> directly, since attribute arguments must be constants.
    /// </summary>
    public TimeSpanIntervalScheduleAttribute(int hours, int minutes, int seconds)
        : base(new TimeSpan(hours, minutes, seconds).ToString())
    {
    }

    /// <inheritdoc/>
    public override string ExpressionTypeId => TimeSpanIntervalExprCompiler.TypeId;
}
