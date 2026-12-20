namespace JobMaster.NCrontab;

/// <summary>Declares a static recurring schedule using a standard cron expression, compiled via NCrontab.</summary>
public sealed class NCrontabScheduleAttribute : RecurringScheduleAttribute
{
    /// <summary>
    /// Initializes the attribute with an NCrontab cron expression: 5 fields, or 6 when the first one is seconds.
    /// </summary>
    public NCrontabScheduleAttribute(string expression) : base(expression) { }

    /// <inheritdoc/>
    public override string ExpressionTypeId => NCrontabExprCompiler.TypeId;
}
