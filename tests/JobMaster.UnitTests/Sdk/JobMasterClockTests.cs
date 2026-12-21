using FluentAssertions;
using JobMaster.Sdk.Utils;

namespace JobMaster.UnitTests.Sdk;

public class JobMasterClockTests
{
    [Fact]
    public void NowUtcWithSkewTolerance_IsNowMinusPadding()
    {
        var before = DateTime.UtcNow;
        var result = JobMasterClock.NowUtcWithMaxSkewTolerance();
        var after = DateTime.UtcNow;

        result.Should().BeOnOrAfter(before - JobMasterClock.MaxClockSkewPadding)
            .And.BeOnOrBefore(after - JobMasterClock.MaxClockSkewPadding);
    }

    [Fact]
    public void NowUtcPlusSkewTolerance_IsNowPlusPadding()
    {
        var before = DateTime.UtcNow;
        var result = JobMasterClock.NowUtcPlusMaxSkewTolerance();
        var after = DateTime.UtcNow;

        result.Should().BeOnOrAfter(before + JobMasterClock.MaxClockSkewPadding)
            .And.BeOnOrBefore(after + JobMasterClock.MaxClockSkewPadding);
        result.Kind.Should().Be(DateTimeKind.Utc);
    }
}
