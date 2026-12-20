namespace JobMaster.Cronos;

/// <summary>Declares a static recurring schedule using a standard cron expression, compiled via Cronos.</summary>
public sealed class CronosScheduleAttribute : RecurringScheduleAttribute
{
    /// <summary>
    /// Initializes the attribute with a Cronos cron expression: 5 fields, or 6 when the first one is seconds.
    /// </summary>
    public CronosScheduleAttribute(string expression) : base(expression) { }

    /// <inheritdoc/>
    public override string ExpressionTypeId => CronosExprCompiler.TypeId;
}
