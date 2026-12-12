using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

/// <summary>
/// Runs on the receiving side of a cross-cluster job transfer: either an <c>Archived</c> cluster
/// (finalized jobs being purged elsewhere) or an <c>Active</c> cluster (jobs being migrated off a
/// <c>Migrating</c> cluster). The sending cluster resolves this service for the target cluster and never
/// touches the target's <see cref="Repositories.IMasterJobsRepository"/> directly.
/// </summary>
public interface IMasterJobIntakeService : IJobMasterClusterAwareService
{
    /// <summary>
    /// Inserts each job that doesn't already exist in this cluster, reassigning it here first. The
    /// required incoming status depends on this cluster's own mode: a final status on an Archived
    /// cluster, <c>OnMaster</c> on an Active cluster (receiving a migrated job) — throws otherwise.
    /// Existing rows are left untouched. <paramref name="jobExecutions"/> and
    /// <paramref name="jobExecutionLogs"/> travel alongside their parent job — only copied for jobs that
    /// were actually newly inserted here, silently dropped for jobs that already existed.
    /// Returns the ids confirmed in this cluster (inserted now or already there). Callers must only delete
    /// these from the source: a job missing from the result may not have been saved.
    /// </summary>
    Task<IList<Guid>> BulkInsertIfNotExistsAsync(IList<JobRecord> jobs, IList<JobExecutionRecord> jobExecutions, IList<LogRecord> jobExecutionLogs);
}
