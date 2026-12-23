using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk.Utils.Clock;
using Xunit;

namespace JobMaster.IntegrationTests.RepoConformance.Clock;

public abstract class RepositoryClockConformanceTests<TFixture>
    where TFixture : RepositoryFixtureBase
{
    protected TFixture Fixture { get; }

    protected RepositoryClockConformanceTests(TFixture fixture)
    {
        Fixture = fixture;
    }

    internal IMasterClockRepository Repo => Fixture.MasterClock;

    // The test databases run on this machine (Docker), so their clock is this process's clock.
    [Fact]
    public async Task GetUtcNowAsync_ReturnsTheServerTimeInUtc()
    {
        var before = DateTime.UtcNow;
        var databaseUtcNow = await Repo.GetUtcNowAsync();
        var after = DateTime.UtcNow;

        Assert.Equal(DateTimeKind.Utc, databaseUtcNow.Kind);
        Assert.InRange(databaseUtcNow, before.AddSeconds(-2), after.AddSeconds(2));
    }

    [Fact]
    public async Task GetUtcNowAsync_MovesForward()
    {
        var first = await Repo.GetUtcNowAsync();
        await Task.Delay(TimeSpan.FromMilliseconds(50));
        var second = await Repo.GetUtcNowAsync();

        Assert.True(second > first, $"Expected {second:O} after {first:O}.");
    }

    [Fact]
    public async Task MeasureAsync_WithTheRealDatabase_MeasuresAboutZero()
    {
        var clusterId = $"clock-{Guid.NewGuid():N}";
        try
        {
            var skew = await new JobMasterDbClockSkewUpdater(clusterId, Repo, new NoLogWriter()).MeasureAsync();

            Assert.NotNull(skew);
            Assert.InRange(skew!.Value, TimeSpan.FromSeconds(-2), TimeSpan.FromSeconds(2));
        }
        finally
        {
            JobMasterClock.ClearDbClockSkew(clusterId);
        }
    }

    private sealed class NoLogWriter : IJobMasterLogWriter
    {
        public void Log(JobMasterLogLevel level, string message, JobMasterLogCategory? category = null,
            string? referenceId = null, Exception? exception = null, string? sourceMember = null,
            string? sourceFile = null, int? sourceLine = null)
        {
        }
    }
}
