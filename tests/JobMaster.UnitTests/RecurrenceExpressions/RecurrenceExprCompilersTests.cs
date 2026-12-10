using FluentAssertions;
using JobMaster.Engine.Scheduling;
using JobMaster.Extensibility;
using JobMaster.RecurrenceExpressions.NaturalCron;
using JobMaster.RecurrenceExpressions.TimeSpanInterval;

namespace JobMaster.UnitTests.RecurrenceExpressions;

// The registry is process-wide: every test uses its own type IDs so it can't affect another test.
public class RecurrenceExprCompilersTests
{
    [Fact]
    public void BuiltInCompilers_AreRegisteredWithoutAnySetup()
    {
        RecurrenceExprCompilers.Compile(NaturalCronExprCompiler.TypeId, "every 6 minutes")
            .ExpressionTypeId.Should().Be(NaturalCronExprCompiler.TypeId);
        RecurrenceExprCompilers.Compile(TimeSpanIntervalExprCompiler.TypeId, "00:00:25")
            .ExpressionTypeId.Should().Be(TimeSpanIntervalExprCompiler.TypeId);
    }

    [Fact]
    public void Register_ReplacesAnExistingCompilerByDefault()
    {
        var typeId = NewTypeId();
        var first = new FakeCompiler(typeId);
        var second = new FakeCompiler(typeId);

        RecurrenceExprCompilers.Register(first);
        RecurrenceExprCompilers.Register(second);

        RecurrenceExprCompilers.TryGetCompiler(typeId).Should().BeSameAs(second);
    }

    [Fact]
    public void Register_WithReplaceIfExistsFalse_KeepsTheExistingCompiler()
    {
        var typeId = NewTypeId();
        var first = new FakeCompiler(typeId);

        RecurrenceExprCompilers.Register(first);
        RecurrenceExprCompilers.Register(new FakeCompiler(typeId), replaceIfExists: false);

        RecurrenceExprCompilers.TryGetCompiler(typeId).Should().BeSameAs(first);
    }

    [Fact]
    public void Compile_UnknownType_Throws()
    {
        var act = () => RecurrenceExprCompilers.Compile(NewTypeId(), "anything");

        act.Should().Throw<ArgumentException>().WithMessage("Unknown recurrence type*");
    }

    [Fact]
    public void Recurring_WithAnExpressionOfAnUnregisteredType_ThrowsBeforeSaving()
    {
        // e.g. CronosRecurring without AddJobMasterCronos(): the schedule could be saved but never read back.
        var expr = new FakeCompiler(NewTypeId()).Compile("anything");

        var act = () => JobMasterScheduler.Instance.Recurring<PlainHandler>(expr);

        act.Should().Throw<ArgumentException>().WithMessage("Unknown recurrence type*");
    }

    [Fact]
    public void StaticDefinitionAdd_WithAnExpressionOfAnUnregisteredType_Throws()
    {
        var expr = new FakeCompiler(NewTypeId()).Compile("anything");
        var collection = new RecurringScheduleDefinitionCollection(
            new StaticRecurringSchedulesProfileInfo("profile", "cluster", workerLane: null), "cluster");

        var act = () => collection.Add<PlainHandler>(expr);

        act.Should().Throw<ArgumentException>().WithMessage("Unknown recurrence type*");
    }

    private static string NewTypeId() => "Test-" + Guid.NewGuid().ToString("N");

    private sealed class PlainHandler : IJobMasterHandler
    {
        public Task HandleAsync(JobContext job) => Task.CompletedTask;
    }

    private sealed class FakeCompiler : IRecurrenceExprCompiler
    {
        public FakeCompiler(string typeId) => ExpressionTypeId = typeId;

        public string ExpressionTypeId { get; }

        public IRecurrenceCompiledExpr? TryCompile(string expression) => Compile(expression);

        public IRecurrenceCompiledExpr Compile(string expression) => new FakeExpr(ExpressionTypeId, expression);
    }

    private sealed class FakeExpr : IRecurrenceCompiledExpr
    {
        public FakeExpr(string typeId, string expression)
        {
            ExpressionTypeId = typeId;
            Expression = expression;
        }

        public string ExpressionTypeId { get; }

        public string Expression { get; }

        public DateTime? GetNextOccurrence(DateTime dateTime, string ianaTimeZoneId) => null;

        public bool HasEnded(DateTime dateTime, string ianaTimeZoneId) => true;
    }
}
