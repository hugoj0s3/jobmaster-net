using FluentAssertions;
using JobMaster.Cronos;
using JobMaster.NCrontab;
using JobMaster.RecurrenceExpressions.NaturalCron;
using JobMaster.RecurrenceExpressions.TimeSpanInterval;

namespace JobMaster.UnitTests.Abstractions.StaticRecurringSchedules;

public class RecurringScheduleAttributeTests
{
    [Fact]
    public void NaturalCronScheduleAttribute_ExposesExpressionAndTypeId()
    {
        var attr = new NaturalCronScheduleAttribute("every 6 minutes");

        attr.Expression.Should().Be("every 6 minutes");
        attr.ExpressionTypeId.Should().Be(NaturalCronExprCompiler.TypeId);
    }

    [Fact]
    public void TimeSpanIntervalScheduleAttribute_ExposesExpressionAndTypeId()
    {
        var attr = new TimeSpanIntervalScheduleAttribute("00:06:00");

        attr.Expression.Should().Be("00:06:00");
        attr.ExpressionTypeId.Should().Be(TimeSpanIntervalExprCompiler.TypeId);
    }

    [Theory]
    [InlineData(0, 6, 0, "00:06:00")]
    [InlineData(0, 0, 15, "00:00:15")]
    [InlineData(36, 0, 0, "1.12:00:00")]
    public void TimeSpanIntervalScheduleAttribute_FromParts_BuildsExpressionTheCompilerParses(
        int hours, int minutes, int seconds, string expected)
    {
        var attr = new TimeSpanIntervalScheduleAttribute(hours, minutes, seconds);

        attr.Expression.Should().Be(expected);
        attr.ExpressionTypeId.Should().Be(TimeSpanIntervalExprCompiler.TypeId);
        new TimeSpanIntervalExprCompiler().TryCompile(attr.Expression).Should().NotBeNull();
    }

    [Fact]
    public void CronosScheduleAttribute_ExposesExpressionAndTypeId()
    {
        var attr = new CronosScheduleAttribute("*/6 * * * *");

        attr.Expression.Should().Be("*/6 * * * *");
        attr.ExpressionTypeId.Should().Be(CronosExprCompiler.TypeId);
    }

    [Fact]
    public void NCrontabScheduleAttribute_ExposesExpressionAndTypeId()
    {
        var attr = new NCrontabScheduleAttribute("*/6 * * * *");

        attr.Expression.Should().Be("*/6 * * * *");
        attr.ExpressionTypeId.Should().Be(NCrontabExprCompiler.TypeId);
    }
}
