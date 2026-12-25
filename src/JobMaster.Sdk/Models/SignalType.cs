namespace JobMaster.Sdk.Models;

/// <summary>
/// What a signal asks, and so which kind of resource it's for: one value per resource and request, so a mismatch such
/// as "abort a worker" can't be written. Stored in its own generic record group, so the values never change.
/// </summary>
public enum SignalType
{
    /// <summary>Abort a job. Resource: the job.</summary>
    JobAbort = 1,

    /// <summary>Stop a worker after a grace period. Resource: the worker.</summary>
    WorkerGracefulStop = 2,

    /// <summary>Stop a worker now. Resource: the worker.</summary>
    WorkerImmediateStop = 3,
}
