namespace JobMaster;

/// <summary>
/// Implement this interface to define a job handler.
/// Each implementation represents one job type; the runtime invokes
/// <see cref="HandleAsync"/> when a scheduled job of that type is due.
/// Handlers are found and registered automatically when the cluster is added. Register one yourself before
/// <c>AddJobMasterCluster</c> only to change its lifetime or how it's created.
/// </summary>
public interface IJobMasterHandler
{
    /// <summary>
    /// Executes the job. Called by the runtime when the job is due.
    /// </summary>
    /// <param name="job">Context object containing the job's payload, metadata, and scheduling information.</param>
    Task HandleAsync(JobContext job);
}

/// <summary>Old name of <see cref="IJobMasterHandler"/>.</summary>
[Obsolete("IJobHandler has been renamed to IJobMasterHandler. Implement IJobMasterHandler instead; this alias will be removed in a future release.")]
public interface IJobHandler : IJobMasterHandler
{
}
