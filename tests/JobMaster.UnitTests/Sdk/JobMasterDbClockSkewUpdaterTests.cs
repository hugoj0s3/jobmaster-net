using FluentAssertions;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Utils.Clock;

namespace JobMaster.UnitTests.Sdk;

public class JobMasterDbClockSkewUpdaterTests
{
    // --- Validate ---

    [Theory]
    [InlineData(0)]
    [InlineData(7.5)]
    [InlineData(-7.5)]
    [InlineData(3)]
    public void Validate_WithinLimit_ShouldPass(double seconds)
    {
        JobMasterDbClockSkewUpdater.Validate("c1", TimeSpan.FromSeconds(seconds)).Should().BeNull();
    }

    [Fact]
    public void Validate_DatabaseAhead_ShouldSayMachineIsBehind()
    {
        // Skew is database time minus this machine's time: positive = this machine is behind.
        JobMasterDbClockSkewUpdater.Validate("c1", TimeSpan.FromSeconds(12.3))
            .Should().Contain("12.3 s behind the master database of cluster 'c1'")
            .And.Contain("the limit is 7.5 s")
            .And.Contain("NTP");
    }

    [Fact]
    public void Validate_DatabaseBehind_ShouldSayMachineIsAhead()
    {
        JobMasterDbClockSkewUpdater.Validate("c1", TimeSpan.FromSeconds(-8))
            .Should().Contain("8.0 s ahead of the master database of cluster 'c1'");
    }

    // --- Measuring ---

    [Fact]
    public void ComputeClockSkew_UsesTheMiddleOfTheCall()
    {
        var before = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
        var after = before.AddMilliseconds(200);
        var databaseUtcNow = before.AddSeconds(10);

        JobMasterDbClockSkewUpdater.ComputeClockSkew(before, databaseUtcNow, after)
            .Should().Be(TimeSpan.FromSeconds(10) - TimeSpan.FromMilliseconds(100));
    }

    [Fact]
    public async Task MeasureAsync_RecordsDatabaseTimeMinusThisProcessTime()
    {
        var clusterId = NewClusterId();
        var repository = new FakeClockRepository(TimeSpan.FromSeconds(-20));
        try
        {
            var skew = await new JobMasterDbClockSkewUpdater(clusterId, repository, new FakeLogWriter()).MeasureAsync();

            skew.Should().NotBeNull();
            skew!.Value.Should().BeCloseTo(TimeSpan.FromSeconds(-20), TimeSpan.FromMilliseconds(200));
            JobMasterClock.GetDbClockSkew(clusterId).Should().Be(skew.Value);
        }
        finally
        {
            JobMasterClock.ClearDbClockSkew(clusterId);
        }
    }

    [Fact]
    public async Task MeasureAsync_WithSlowRoundTrip_KeepsThePreviousMeasurement()
    {
        var clusterId = NewClusterId();
        JobMasterClock.SetDbClockSkew(clusterId, TimeSpan.FromSeconds(3));
        var repository = new FakeClockRepository(TimeSpan.FromSeconds(-20), delay: SlowerThanTheLimit);
        try
        {
            var skew = await new JobMasterDbClockSkewUpdater(clusterId, repository, new FakeLogWriter()).MeasureAsync();

            skew.Should().BeNull();
            JobMasterClock.GetDbClockSkew(clusterId).Should().Be(TimeSpan.FromSeconds(3));
        }
        finally
        {
            JobMasterClock.ClearDbClockSkew(clusterId);
        }
    }

    // --- At startup ---

    [Fact]
    public async Task UpdateOnStartupAsync_WithinLimit_ReturnsNullAndRecordsTheSkew()
    {
        var clusterId = NewClusterId();
        var logger = new FakeLogWriter();
        var updater = new JobMasterDbClockSkewUpdater(clusterId, new FakeClockRepository(TimeSpan.FromSeconds(2)), logger);
        try
        {
            (await updater.UpdateAndValidateAsync()).Should().BeNull();

            JobMasterClock.GetDbClockSkew(clusterId).Should().BeCloseTo(TimeSpan.FromSeconds(2), TimeSpan.FromMilliseconds(200));
            logger.Entries.Should().BeEmpty();
        }
        finally
        {
            JobMasterClock.ClearDbClockSkew(clusterId);
        }
    }

    [Fact]
    public async Task UpdateOnStartupAsync_TooFar_ReturnsTheErrorAndStillRecordsTheSkew()
    {
        var clusterId = NewClusterId();
        var updater = new JobMasterDbClockSkewUpdater(clusterId, new FakeClockRepository(TimeSpan.FromSeconds(-20)), new FakeLogWriter());
        try
        {
            (await updater.UpdateAndValidateAsync()).Should().Contain("ahead of the master database").And.Contain(clusterId);

            JobMasterClock.TryGetDbClockSkew(clusterId).Should().NotBeNull();
        }
        finally
        {
            JobMasterClock.ClearDbClockSkew(clusterId);
        }
    }

    [Fact]
    public async Task UpdateOnStartupAsync_FailsTwiceThenReads_UsesTheThirdAttempt()
    {
        var clusterId = NewClusterId();
        var logger = new FakeLogWriter();
        var repository = new FakeClockRepository(TimeSpan.FromSeconds(1), failures: 2);
        var updater = new JobMasterDbClockSkewUpdater(clusterId, repository, logger);
        try
        {
            (await updater.UpdateAndValidateAsync()).Should().BeNull();

            repository.Calls.Should().Be(3);
            JobMasterClock.TryGetDbClockSkew(clusterId).Should().NotBeNull();
            logger.Entries.Should().BeEmpty();
        }
        finally
        {
            JobMasterClock.ClearDbClockSkew(clusterId);
        }
    }

    [Fact]
    public async Task UpdateOnStartupAsync_AlwaysFails_WarnsAndDoesNotFailTheStart()
    {
        var clusterId = NewClusterId();
        var logger = new FakeLogWriter();
        var repository = new FakeClockRepository(TimeSpan.Zero, failures: int.MaxValue);
        var updater = new JobMasterDbClockSkewUpdater(clusterId, repository, logger);

        (await updater.UpdateAndValidateAsync()).Should().BeNull();

        repository.Calls.Should().Be(3);
        JobMasterClock.TryGetDbClockSkew(clusterId).Should().BeNull();
        logger.Entries.Should().ContainSingle(e => e.Level == JobMasterLogLevel.Warning && e.Message.Contains("Couldn't read"));
    }

    [Fact]
    public async Task UpdateOnStartupAsync_AlwaysSlow_WarnsAndDoesNotFailTheStart()
    {
        var clusterId = NewClusterId();
        var logger = new FakeLogWriter();
        var repository = new FakeClockRepository(TimeSpan.FromSeconds(-20), delay: SlowerThanTheLimit);
        var updater = new JobMasterDbClockSkewUpdater(clusterId, repository, logger);

        (await updater.UpdateAndValidateAsync()).Should().BeNull();

        repository.Calls.Should().Be(3);
        JobMasterClock.TryGetDbClockSkew(clusterId).Should().BeNull();
        logger.Entries.Should().ContainSingle(e => e.Level == JobMasterLogLevel.Warning && e.Message.Contains("took longer than"));
    }

    // --- While running ---

    [Fact]
    public async Task UpdateAsync_TooFar_LogsAnErrorAndStillRecordsTheSkew()
    {
        var clusterId = NewClusterId();
        var logger = new FakeLogWriter();
        var updater = new JobMasterDbClockSkewUpdater(clusterId, new FakeClockRepository(TimeSpan.FromSeconds(10)), logger);
        try
        {
            await updater.UpdateAsync();

            logger.Entries.Should().ContainSingle(e =>
                e.Level == JobMasterLogLevel.Error && e.Message.Contains("behind the master database") &&
                e.Category == JobMasterLogCategory.Cluster && e.ReferenceId == clusterId);
            JobMasterClock.GetDbClockSkew(clusterId).Should().BeCloseTo(TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(200));
        }
        finally
        {
            JobMasterClock.ClearDbClockSkew(clusterId);
        }
    }

    [Fact]
    public async Task UpdateAsync_ReadFails_WarnsOnceWithoutRetrying()
    {
        var clusterId = NewClusterId();
        var logger = new FakeLogWriter();
        var repository = new FakeClockRepository(TimeSpan.Zero, failures: int.MaxValue);
        var updater = new JobMasterDbClockSkewUpdater(clusterId, repository, logger);

        await updater.UpdateAsync();

        repository.Calls.Should().Be(1);
        logger.Entries.Should().ContainSingle(e => e.Level == JobMasterLogLevel.Warning);
    }

    [Fact]
    public async Task RunPeriodicallyAsync_StopsWhenCancelled()
    {
        using var stop = new CancellationTokenSource();
        var repository = new FakeClockRepository(TimeSpan.Zero);
        var updater = new JobMasterDbClockSkewUpdater(NewClusterId(), repository, new FakeLogWriter());

        var run = updater.RunPeriodicallyAsync(stop.Token);
        stop.Cancel();

        (await Task.WhenAny(run, Task.Delay(TimeSpan.FromSeconds(5)))).Should().BeSameAs(run);
        repository.Calls.Should().Be(0);
    }

    private static readonly TimeSpan SlowerThanTheLimit = JobMasterClock.MaxClockSkewRoundTrip + TimeSpan.FromMilliseconds(200);

    private static string NewClusterId() => $"clock-{Guid.NewGuid():N}";

    private sealed class FakeClockRepository : IMasterClockRepository
    {
        private readonly TimeSpan databaseOffset;
        private readonly TimeSpan delay;
        private readonly int failures;

        public FakeClockRepository(TimeSpan databaseOffset, TimeSpan? delay = null, int failures = 0)
        {
            this.databaseOffset = databaseOffset;
            this.delay = delay ?? TimeSpan.Zero;
            this.failures = failures;
        }

        public int Calls { get; private set; }

        public async Task<DateTime> GetUtcNowAsync()
        {
            Calls++;
            if (Calls <= failures)
            {
                throw new InvalidOperationException("database unavailable");
            }

            if (delay > TimeSpan.Zero)
            {
                await Task.Delay(delay);
            }

            return DateTime.UtcNow.Add(databaseOffset);
        }
    }

    private sealed class FakeLogWriter : IJobMasterLogWriter
    {
        public List<(JobMasterLogLevel Level, string Message, JobMasterLogCategory? Category, string? ReferenceId)> Entries { get; } = new();

        public void Log(JobMasterLogLevel level, string message, JobMasterLogCategory? category = null,
            string? referenceId = null, Exception? exception = null, string? sourceMember = null,
            string? sourceFile = null, int? sourceLine = null)
        {
            Entries.Add((level, message, category, referenceId));
        }
    }
}
