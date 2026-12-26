using System.Globalization;

namespace JobMaster.Sdk.Models;

/// <summary>
/// The <see cref="SignalType.WorkerGracefulStop"/> and <see cref="SignalType.WorkerImmediateStop"/> signals: the
/// resource ID is the worker's ID. A graceful stop carries its period.
/// </summary>
public static class WorkerStopSignals
{
    /// <summary>The key in <see cref="SignalRecord.Data"/> of a graceful stop's period (<c>c</c> format, e.g. <c>00:15:00</c>).</summary>
    public const string GracefulStopPeriodKey = "GracefulStopPeriod";

    /// <summary>The data of a graceful stop that runs the worker's jobs for <paramref name="period"/>, then stops it.</summary>
    public static IDictionary<string, string> GracefulStopData(TimeSpan period) => new Dictionary<string, string>
    {
        [GracefulStopPeriodKey] = period.ToString("c", CultureInfo.InvariantCulture),
    };

    /// <summary>A graceful stop's period; <see langword="null"/> when the signal doesn't carry one that can be read.</summary>
    public static TimeSpan? TryReadGracefulStopPeriod(SignalRecord signal)
    {
        if (!signal.Data.TryGetValue(GracefulStopPeriodKey, out var text))
        {
            return null;
        }

        if (!TimeSpan.TryParseExact(text, "c", CultureInfo.InvariantCulture, out var period))
        {
            return null;
        }

        return period;
    }
}
