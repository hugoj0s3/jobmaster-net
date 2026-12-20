using JobMaster.RecurrenceExpressions.NaturalCron;

namespace JobMaster;

/// <summary>
/// Declares a static recurring schedule using a NaturalCron expression (e.g. <c>"every 6 minutes"</c>)
/// directly on the job handler class. See <see cref="RecurringScheduleAttribute"/>.
/// </summary>
public sealed class NaturalCronScheduleAttribute : RecurringScheduleAttribute
{
    /// <summary>Initializes the attribute with a NaturalCron expression.</summary>
    /// <param name="expression">The NaturalCron expression, e.g. <c>"every 6 minutes"</c>.</param>
    public NaturalCronScheduleAttribute(string expression) : base(expression)
    {
    }

    /// <inheritdoc/>
    public override string ExpressionTypeId => NaturalCronExprCompiler.TypeId;
}
