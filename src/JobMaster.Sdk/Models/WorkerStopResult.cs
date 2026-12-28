namespace JobMaster.Sdk.Models;

/// <summary>The answer to a request to stop a worker.</summary>
public enum WorkerStopResult
{
    /// <summary>No such worker.</summary>
    NotFound = 1,

    /// <summary>Not stopped: the worker isn't alive (no recent heartbeat), so it would never read the request.</summary>
    NotAccepted = 2,

    /// <summary>
    /// The stop was requested, or already was: the worker reads the request within seconds and stops. Not guaranteed: the
    /// worker can die first.
    /// </summary>
    Accepted = 3,
}
