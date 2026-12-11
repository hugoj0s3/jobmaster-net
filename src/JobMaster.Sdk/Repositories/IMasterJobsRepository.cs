using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Repositories;

/// <summary>
/// Stores jobs and their execution history for one cluster.
/// Writes set the new <see cref="JobRecord.Version"/> on the record they were given; <c>Update</c> throws
/// <see cref="StorageVersionConflictException"/> when the stored version differs. Adding an id that already exists fails
/// with <see cref="StorageDuplicateException"/>, or with a database error that the provider's exception identifier
/// reports as a duplicate.
/// </summary>
public interface IMasterJobsRepository
{
    void Add(JobRecord job);
    Task AddAsync(JobRecord job);
    void Update(JobRecord job, JobExecutionRecord? addJobExecution = null);
    Task UpdateAsync(JobRecord job, JobExecutionRecord? addJobExecution = null);
    Task AddJobExecutionAsync(JobExecutionRecord jobExecution);
    Task<IList<JobExecutionRecord>> QueryJobExecutionsAsync(Guid jobId);

    /// <summary>Returns all JobExecutions belonging to any of the given job ids.</summary>
    Task<IList<JobExecutionRecord>> QueryJobExecutionsForJobsAsync(IList<Guid> jobIds);

    bool Exists(Guid jobId);
    Task<bool> ExistsAsync(Guid jobId);

    /// <summary>Returns which of <paramref name="jobIds"/> exist in this repository's cluster.</summary>
    Task<IList<Guid>> QueryExistingIdsAsync(IList<Guid> jobIds);

    IList<JobRecord> Query(JobQueryCriteria query);
    Task<IList<JobRecord>> QueryAsync(JobQueryCriteria query);
    
    JobRecord? Get(Guid jobId);
    
    Task<JobRecord?> GetAsync(Guid jobId);
    
    long Count(JobQueryCriteria query);
    /// <summary>
    /// Returns the count of unacquired <c>OnMaster</c> jobs matching the criteria and the earliest
    /// <c>NextPlanExecutionAt</c> among them. MetadataFilters are not supported and will throw.
    /// </summary>
    Task<JobProbeResult> ProbeForAcquireAsync(JobQueryCriteria query);
    
    Task BulkUpdateAsync(BulkJobUpdateRequest request);
    
    Task<IList<JobRecord>> BulkUpdateAsync(IList<JobRecord> jobRawModels);

    /// <summary>
    /// Purges finalized jobs older than the cutoff and returns the ids that were deleted (so callers can
    /// clean up related data, e.g. JobExecution-category logs, without a second full-row query).
    /// </summary>
    Task<IList<Guid>> PurgeFinalizedAsync(DateTime cutoffUtc, int limit);
    Task<IList<JobRecord>> AcquireAndFetchAsync(JobQueryCriteria query, Guid partitionLockId, DateTime expiresAtUtc);

    /// <summary>
    /// Selects finalized jobs eligible for purging (same candidate criteria as <see cref="PurgeFinalizedAsync"/>)
    /// as full rows, without deleting them. Used by the archive-then-delete flow.
    /// </summary>
    Task<IList<JobRecord>> QueryFinalizedToPurgeAsync(DateTime cutoffUtc, int limit);

    /// <summary>
    /// Deletes the given jobs (plus their metadata and job executions). Shared by
    /// <see cref="PurgeFinalizedAsync"/> and the archive-then-delete flow.
    /// </summary>
    Task<int> DeleteByIdsAsync(IList<Guid> ids);

    /// <summary>
    /// Inserts each job that doesn't already exist (by cluster id + id) in this repository's cluster,
    /// plus every JobExecutionRecord in <paramref name="jobExecutions"/> whose JobId belongs to a job that was
    /// actually newly inserted (mirrors how JobMetadata is only copied for newly-inserted jobs — if the
    /// job already existed here, its executions are assumed to already have been archived on a prior run
    /// and are left untouched). Executions for jobs that were skipped (already existed) are silently
    /// dropped from the insert, not treated as an error. Every job must be in a final status. Returns the
    /// ids of the jobs actually newly inserted, so callers can apply the same "only newly-inserted"
    /// filtering to other data that travels alongside jobs but isn't stored by this repository (e.g. logs).
    /// </summary>
    Task<IList<Guid>> BulkInsertIfNotExistsAsync(IList<JobRecord> jobs, IList<JobExecutionRecord> jobExecutions);
}