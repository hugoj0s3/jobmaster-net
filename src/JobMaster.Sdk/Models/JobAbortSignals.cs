using System.Globalization;
using JobMaster.Sdk.Utils;

namespace JobMaster.Sdk.Models;

/// <summary>
/// The <see cref="SignalType.JobAbort"/> signal: asks to abort one run of a job, the one with the
/// <see cref="JobRecord.ScheduledAt"/> it carries. A job rescheduled since is a new run, so the signal doesn't apply to it.
/// </summary>
public static class JobAbortSignals
{
    /// <summary>The key in <see cref="SignalRecord.Data"/> of the run's <see cref="JobRecord.ScheduledAt"/> (round-trip format).</summary>
    public const string ScheduledAtKey = "ScheduledAt";

    /// <summary>
    /// Run times closer than this are the same run: a storage can round a time (e.g. to a few milliseconds), so the
    /// same time can come back slightly different.
    /// </summary>
    public static readonly TimeSpan SameRunTolerance = TimeSpan.FromSeconds(1);

    /// <summary>The signal's resource ID for a job: its ID in <c>N</c> format (an entry ID can't hold base64).</summary>
    public static string ResourceId(Guid jobId) => jobId.ToString("N");

    /// <summary>The signal's data asking to abort the run scheduled at <paramref name="scheduledAt"/>.</summary>
    public static IDictionary<string, string> Data(DateTime scheduledAt) => new Dictionary<string, string>
    {
        [ScheduledAtKey] = DateTime.SpecifyKind(scheduledAt, DateTimeKind.Utc).ToString("O", CultureInfo.InvariantCulture),
    };

    /// <summary>Reads the job and the run a signal is for; <see langword="null"/> when it isn't a valid abort signal.</summary>
    public static JobAbortSignalData? TryRead(SignalRecord signal)
    {
        if (signal.Type != SignalType.JobAbort) return null;
        
        var jobId = GuidBase64Util.TryParseFlexible(signal.ResourceId);
        
        if (!jobId.HasValue) return null;
        
        if (!signal.Data.TryGetValue(ScheduledAtKey, out var text) ||
            !DateTime.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var scheduledAt))
        {
            return null;
        }

        return new JobAbortSignalData
        {
            JobId = jobId.Value, 
            ScheduledAt = scheduledAt.ToUniversalTime(),
        };
    }

    /// <summary>Whether a signal for the run scheduled at <paramref name="scheduledAt"/> applies to the job as it is now.</summary>
    public static bool IsForRun(DateTime scheduledAt, JobRecord job)
        => Math.Abs((scheduledAt - job.ScheduledAt).Ticks) < SameRunTolerance.Ticks;
}
