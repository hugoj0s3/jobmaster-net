namespace JobMaster;

/// <summary>The answer to <see cref="IJobMasterScheduler.TryAbortJobAsync"/>.</summary>
public enum JobAbortResult
{
    /// <summary>No such job on master.</summary>
    NotFound = 1,

    /// <summary>Not aborted: the job has ended, or it can still be cancelled (cancel it instead).</summary>
    NotAccepted = 2,

    /// <summary>
    /// The abort was requested, or already was: the worker running the job tries to abort it. Not guaranteed: the job
    /// can still finish, or end some other way.
    /// </summary>
    Accepted = 3,
}
