namespace JobMaster.Api.Models;

/// <summary>Body of <c>POST /{clusterId}/workers/{workerId}/stop</c>.</summary>
internal class ApiStopWorkerRequest
{
    /// <summary>How the worker stops.</summary>
    public ApiWorkerStopMode? Mode { get; set; }

    /// <summary>
    /// Graceful stop only: how long the worker's jobs may run before it stops immediately. At least 5 minutes; when
    /// not given, the default period.
    /// </summary>
    public TimeSpan? GracePeriod { get; set; }
}

/// <summary>How a worker stops.</summary>
internal enum ApiWorkerStopMode
{
    /// <summary>Takes no new jobs, runs the ones it has for the grace period, then stops immediately.</summary>
    Graceful = 1,

    /// <summary>Stops now: its running jobs get a short moment to end, the others go back to master.</summary>
    Immediate = 2,
}
