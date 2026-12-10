using System.Collections.Concurrent;
using JobMaster.Engine.RecurrenceExpressions;
using JobMaster.RecurrenceExpressions.NaturalCron;
using JobMaster.RecurrenceExpressions.TimeSpanInterval;

namespace JobMaster.Extensibility;

/// <summary>
/// The recurrence compilers JobMaster knows, by <see cref="IRecurrenceExprCompiler.ExpressionTypeId"/>, and compiling
/// expressions with them.
/// <para>
/// The built-in <c>NaturalCron</c> and <c>TimeSpanInterval</c> compilers are always registered. Compilers from other
/// packages are registered by their setup call (<c>AddJobMasterCronos()</c>, <c>AddJobMasterNCrontab()</c>). Register
/// a custom compiler with <see cref="Register"/> before <c>AddJobMasterCluster</c>, in every app that schedules or runs
/// its schedules.
/// </para>
/// </summary>
public static class RecurrenceExprCompilers
{
    private static readonly ConcurrentDictionary<string, IRecurrenceExprCompiler> Compilers
        = new();

    static RecurrenceExprCompilers()
    {
        Register(new NaturalCronExprCompiler());
        Register(new TimeSpanIntervalExprCompiler());
        Register(new NeverRecursExprCompiler());
    }
    
    /// <summary>
    /// Registers <paramref name="compiler"/> under its <see cref="IRecurrenceExprCompiler.ExpressionTypeId"/>.
    /// If <paramref name="replaceIfExists"/> is <c>false</c>, an existing registration for the same type ID
    /// is kept and <paramref name="compiler"/> is ignored.
    /// </summary>
    public static void Register(IRecurrenceExprCompiler compiler, bool replaceIfExists = true)
    {
        if (compiler is null) throw new ArgumentNullException(nameof(compiler));

        if (replaceIfExists)
        {
            Compilers[compiler.ExpressionTypeId] = compiler;
        }
        else
        {
            Compilers.TryAdd(compiler.ExpressionTypeId, compiler);
        }
    }

    /// <summary>
    /// Compiles <paramref name="expression"/> with the compiler registered for <paramref name="recurrenceTypeId"/>.
    /// Throws <see cref="ArgumentException"/> if the type is unknown or the expression is invalid.
    /// </summary>
    public static IRecurrenceCompiledExpr Compile(string recurrenceTypeId, string expression) =>
        (TryGetCompiler(recurrenceTypeId) ?? throw UnknownType(recurrenceTypeId)).Compile(expression);

    /// <summary>The compiler registered for <paramref name="recurrenceTypeId"/>, or <c>null</c>.</summary>
    internal static IRecurrenceExprCompiler? TryGetCompiler(string recurrenceTypeId) =>
        Compilers.TryGetValue(recurrenceTypeId, out var compiler) ? compiler : null;

    /// <summary>
    /// Throws when no compiler is registered for <paramref name="recurrenceTypeId"/>: a schedule of that type could be
    /// saved but never read back.
    /// </summary>
    internal static void EnsureRegistered(string recurrenceTypeId)
    {
        if (TryGetCompiler(recurrenceTypeId) is null) throw UnknownType(recurrenceTypeId);
    }

    private static ArgumentException UnknownType(string recurrenceTypeId) =>
        new($"Unknown recurrence type: {recurrenceTypeId}. Register its compiler with RecurrenceExprCompilers.Register " +
            "(for Cronos and NCrontab: AddJobMasterCronos() / AddJobMasterNCrontab()).");
}
