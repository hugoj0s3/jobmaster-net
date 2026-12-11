using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IMasterJobsService : IJobMasterClusterAwareService
{
    Task AddAsync(JobRecord jobRaw);
    void Add(JobRecord jobRaw);

    /// <summary>
    /// Inserts each job that isn't on master yet (existing rows are left untouched) and returns every job's status:
    /// inserted now, already on master, or not confirmed (safe to save again). All three keys are always present.
    /// Unlike <see cref="IMasterJobIntakeService"/>, no status rule.
    /// </summary>
    Task<IDictionary<BulkInsertStatus, IList<Guid>>> BulkInsertIfNotExistsAsync(IList<JobRecord> jobs);

    /// <summary>Returns which of <paramref name="jobIds"/> exist on master.</summary>
    Task<IList<Guid>> QueryExistingIdsAsync(IList<Guid> jobIds);

    /// <summary>
    /// When <paramref name="throttler"/> is omitted, routes through the general per-cluster
    /// operation throttler. Pass an explicit throttler (e.g. <see cref="AcquireThrottler"/>, or a
    /// caller-owned instance) to isolate this update from unrelated operations competing for the
    /// same limiter -- e.g. an execution worker persisting completion status shouldn't have to
    /// queue behind whatever else is using the shared general throttler at that moment.
    /// </summary>
    Task UpdateAsync(JobRecord jobRaw, JobExecutionRecord? addJobExecution = null, OperationThrottler? throttler = null);

    /// <inheritdoc cref="UpdateAsync"/>
    void Update(JobRecord jobRaw, JobExecutionRecord? addJobExecution = null, OperationThrottler? throttler = null);
    Task AddJobExecutionAsync(JobExecutionRecord jobExecution);
    Task<IList<JobExecutionRecord>> QueryJobExecutionsAsync(Guid jobId);

    IList<JobRecord> Query(JobQueryCriteria queryCriteria);
    Task<IList<JobRecord>> QueryAsync(JobQueryCriteria queryCriteria);

    Task<IList<JobRecord>> AcquireAndFetchAsync(JobQueryCriteria queryCriteria, DateTime expiresAtUtc);

    long Count(JobQueryCriteria queryCriteria);
    /// <summary>
    /// Cheap probe: returns the count of unacquired <c>OnMaster</c> jobs and the earliest
    /// <c>NextPlanExecutionAt</c>, used by <c>AssignJobsToBucketsRunner</c> to decide
    /// whether to run the imminent or scan-plan assignment path.
    /// </summary>
    Task<JobProbeResult> ProbeForAcquireAsync(JobQueryCriteria queryCriteria);
    bool CheckVersion(Guid jobId, string? version);
    Task<bool> CheckVersionAsync(Guid jobId, string? version);
    JobRecord? Get(Guid jobId);
    Task<JobRecord?> GetAsync(Guid jobId);

    /// <summary>
    /// The same 1-at-a-time, per-cluster throttler used internally by
    /// <see cref="AcquireAndFetchAsync"/> -- exposed so a caller (e.g.
    /// <c>AssignJobsToBucketsRunner</c>'s OnMaster-to-InBucket bulk update, or
    /// <c>WorkerClusterOperations</c>'s dispatch-failure rollback) can explicitly pass it into
    /// <see cref="BulkUpdateAsync(BulkJobUpdateRequest,OperationThrottler)"/> /
    /// <see cref="BulkUpdateAsync(IList{JobRecord},OperationThrottler)"/> when that call must not
    /// run concurrently with another coordinator's acquire/bulk update.
    /// </summary>
    OperationThrottler AcquireThrottler { get; }

    /// <summary>
    /// When <paramref name="throttler"/> is omitted, routes through the general per-cluster
    /// operation throttler. Pass <see cref="AcquireThrottler"/> so this call can't run
    /// concurrently with another coordinator's acquire/bulk update, or any other explicit
    /// throttler instance the caller wants this isolated to.
    /// </summary>
    Task BulkUpdateAsync(BulkJobUpdateRequest request, OperationThrottler? throttler = null);

    /// <inheritdoc cref="BulkUpdateAsync(BulkJobUpdateRequest,OperationThrottler)"/>
    Task<IList<JobRecord>> BulkUpdateAsync(IList<JobRecord> jobs, OperationThrottler? throttler = null);
}