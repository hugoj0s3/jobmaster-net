using FluentAssertions;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Utils.Clock;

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

    [Fact]
    public void DbNowUtcPlusMinSkewTolerance_WithoutMeasurement_IsThisProcessTimePlusPadding()
    {
        var clusterId = NewClusterId();

        JobMasterClock.TryGetDbClockSkew(clusterId).Should().BeNull();
        JobMasterClock.GetDbClockSkew(clusterId).Should().Be(TimeSpan.Zero);

        var before = DateTime.UtcNow;
        var dbNow = JobMasterClock.DbNowUtcPlusMinSkewTolerance(clusterId);
        var after = DateTime.UtcNow;
        dbNow.Should().BeOnOrAfter(before + JobMasterClock.MinClockSkewPadding)
            .And.BeOnOrBefore(after + JobMasterClock.MinClockSkewPadding);
    }

    [Fact]
    public void DbNowUtcPlusMinSkewTolerance_WithMeasurement_AddsTheClusterSkewAndPadding()
    {
        var clusterId = NewClusterId();
        var otherClusterId = NewClusterId();
        var skew = TimeSpan.FromSeconds(30);
        JobMasterClock.SetDbClockSkew(clusterId, skew);
        try
        {
            var before = DateTime.UtcNow;
            var dbNow = JobMasterClock.DbNowUtcPlusMinSkewTolerance(clusterId);
            var dbNowUpperCaseId = JobMasterClock.DbNowUtcPlusMinSkewTolerance(clusterId.ToUpperInvariant());
            var after = DateTime.UtcNow;

            dbNow.Should().BeOnOrAfter(before + skew + JobMasterClock.MinClockSkewPadding)
                .And.BeOnOrBefore(after + skew + JobMasterClock.MinClockSkewPadding);
            dbNowUpperCaseId.Should().BeOnOrAfter(before + skew + JobMasterClock.MinClockSkewPadding)
                .And.BeOnOrBefore(after + skew + JobMasterClock.MinClockSkewPadding);
            JobMasterClock.GetDbClockSkew(otherClusterId).Should().Be(TimeSpan.Zero);
        }
        finally
        {
            JobMasterClock.ClearDbClockSkew(clusterId);
        }

        JobMasterClock.GetDbClockSkew(clusterId).Should().Be(TimeSpan.Zero);
    }

    private static string NewClusterId() => $"clock-{Guid.NewGuid():N}";
}
