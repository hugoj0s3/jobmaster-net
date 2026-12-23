using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Sdk.Utils.Clock;

/// <summary>
/// Keeps one cluster's clock skew in <see cref="JobMasterClock"/> up to date, by reading the master database's time,
/// and checks it against <see cref="JobMasterClock.MaxClockSkewFromDatabase"/>. At startup a clock too far fails the
/// start; while running it's logged as an error and the measured skew is still used.
/// </summary>
public sealed class JobMasterDbClockSkewUpdater
{
    // At startup a measurement that fails or is too slow is retried before starting without one.
    private const int StartupAttempts = 3;
    private static readonly TimeSpan StartupRetryDelay = TimeSpan.FromMilliseconds(500);

    private readonly IMasterClockRepository repository;
    private readonly IJobMasterLogWriter logger;

    public JobMasterDbClockSkewUpdater(
        string clusterId, 
        IMasterClockRepository repository, 
        IJobMasterLogWriter logger)
    {
        ClusterId = clusterId ?? throw new ArgumentNullException(nameof(clusterId));
        this.repository = repository ?? throw new ArgumentNullException(nameof(repository));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public string ClusterId { get; }

    /// <summary>
    /// Measures at startup, retried up to 3 times. Returns why the start must fail (the clock is too far from the
    /// database, see <see cref="Validate"/>), or null. No measurement after the retries only logs a warning: an
    /// unknown skew isn't a bad clock, and this process uses its own clock until a later measurement.
    /// </summary>
    public async Task<string?> UpdateAndValidateAsync()
    {
        TimeSpan? clockSkew = null;
        Exception? lastError = null;
        for (var attempt = 1; attempt <= StartupAttempts && clockSkew == null; attempt++)
        {
            if (attempt > 1)
            {
                await Task.Delay(StartupRetryDelay);
            }

            (clockSkew, lastError) = await TryMeasureAsync();
        }

        if (clockSkew == null)
        {
            if (lastError != null)
            {
                LogReadFailure(lastError);
            }
            else
            {
                logger.Warn(
                    "Couldn't measure this process's clock skew: the master database took longer than " +
                    $"{JobMasterClock.MaxClockSkewRoundTrip.TotalSeconds:0.#} s to answer, {StartupAttempts} times. " +
                    "Starting with this machine's own clock; it's measured again every " +
                    $"{JobMasterClock.ClockSkewMeasureInterval.TotalMinutes:0.#} minutes.",
                    JobMasterLogCategory.Cluster, ClusterId);
            }

            return null;
        }

        return Validate(ClusterId, clockSkew.Value);
    }

    /// <summary>
    /// One measurement, while running. A clock too far from the database is logged as an error, a failed read as a
    /// warning; a slow one is skipped. The previous measurement is used until it's older than
    /// <see cref="JobMasterClock.ClockSkewMaxAge"/>, then this process's own clock.
    /// </summary>
    public async Task UpdateAsync()
    {
        var (clockSkew, error) = await TryMeasureAsync();
        if (error != null)
        {
            LogReadFailure(error);
            return;
        }

        if (clockSkew == null)
        {
            return;
        }

        var tooFarMessage = Validate(ClusterId, clockSkew.Value);
        if (tooFarMessage != null)
        {
            logger.Error(
                $"{tooFarMessage} Times compared across processes (locks, heartbeats, deadlines) may be wrong until it's fixed.",
                JobMasterLogCategory.Cluster, ClusterId);
        }
    }

    /// <summary>
    /// <see cref="UpdateAsync"/> every <see cref="JobMasterClock.ClockSkewMeasureInterval"/>, plus a random
    /// <see cref="JobMasterClock.ClockSkewMeasureJitter"/>, until <paramref name="stopToken"/> is cancelled.
    /// </summary>
    public async Task RunPeriodicallyAsync(CancellationToken stopToken)
    {
        while (!stopToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(NextDelay(), stopToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            await UpdateAsync();
        }
    }

    /// <summary>
    /// Null when this machine's clock is within <see cref="JobMasterClock.MaxClockSkewFromDatabase"/> of the master
    /// database, otherwise what to fix. <paramref name="clockSkew"/> is database time minus this machine's time.
    /// </summary>
    public static string? Validate(string clusterId, TimeSpan clockSkew)
    {
        if (clockSkew.Duration() <= JobMasterClock.MaxClockSkewFromDatabase)
        {
            return null;
        }

        // A positive skew means the database is ahead, so this machine is behind.
        var direction = clockSkew > TimeSpan.Zero ? "behind" : "ahead of";
        return $"This machine's clock is {clockSkew.Duration().TotalSeconds:0.0} s {direction} the master database " +
               $"of cluster '{clusterId}'; the limit is {JobMasterClock.MaxClockSkewFromDatabase.TotalSeconds:0.0} s. " +
               "Synchronize the machine's clock (NTP).";
    }

    /// <summary>
    /// One measurement: reads the database time and records this cluster's skew in <see cref="JobMasterClock"/>.
    /// Returns it, or null when the round trip took longer than <see cref="JobMasterClock.MaxClockSkewRoundTrip"/>
    /// (the previous measurement is kept). Neither checks nor logs, and exceptions from the repository are not caught.
    /// </summary>
    public async Task<TimeSpan?> MeasureAsync()
    {
        var before = DateTime.UtcNow;
        var databaseUtcNow = await repository.GetUtcNowAsync();
        var after = DateTime.UtcNow;

        if (after - before > JobMasterClock.MaxClockSkewRoundTrip)
        {
            return null;
        }

        var clockSkew = ComputeClockSkew(before, DateTime.SpecifyKind(databaseUtcNow, DateTimeKind.Utc), after);
        JobMasterClock.SetDbClockSkew(ClusterId, clockSkew);
        return clockSkew;
    }

    /// <summary>
    /// Database time minus this process's time, taking this process's time as the middle of the call:
    /// <paramref name="databaseUtcNow"/> was read between <paramref name="beforeUtc"/> and <paramref name="afterUtc"/>.
    /// </summary>
    public static TimeSpan ComputeClockSkew(DateTime beforeUtc, DateTime databaseUtcNow, DateTime afterUtc)
    {
        var middle = beforeUtc.AddTicks((afterUtc - beforeUtc).Ticks / 2);
        return databaseUtcNow - middle;
    }

    private static TimeSpan NextDelay()
    {
        var jitterMs = JobMasterRandomUtil.GetInt(0, (int)JobMasterClock.ClockSkewMeasureJitter.TotalMilliseconds + 1);
        return JobMasterClock.ClockSkewMeasureInterval.Add(TimeSpan.FromMilliseconds(jitterMs));
    }

    private async Task<(TimeSpan? ClockSkew, Exception? Error)> TryMeasureAsync()
    {
        try
        {
            return (await MeasureAsync(), null);
        }
        catch (Exception e)
        {
            return (null, e);
        }
    }

    private void LogReadFailure(Exception error)
    {
        logger.Warn(
            $"Couldn't read the master database's time to measure this process's clock skew: {error.Message}",
            JobMasterLogCategory.Cluster, ClusterId, error);
    }
}
