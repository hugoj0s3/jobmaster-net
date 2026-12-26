using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using System.Diagnostics;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine.Services.Master;

internal class MasterJobsService : JobMasterClusterAwareComponent, IMasterJobsService
{
    private IMasterJobsRepository masterJobsRepository = null!;
    private IJobMasterLogger logger = null!;
    private readonly IClusterStorageExceptionClassifier exceptionClassifier;
    private OperationThrottler operationThrottler;
    
    // Serializes AcquireAndFetchAsync/BulkUpdateAsync (when useAcquireThrottler is set) to 1-at-a-time --
    // this is a per-cluster singleton (see ClusterConfigBuilder's AddSingleton registration), so this
    // throttler is shared by every coordinator instance in the cluster, not just one. Keeps one
    // coordinator's bulk-update phase from overlapping with another's acquire; the general,
    // much-higher-capacity operationThrottler would otherwise let those run fully concurrently.
    private OperationThrottler acquireOperationThrottler = new (1, 5000);

    public MasterJobsService(
        JobMasterClusterConnectionConfig clusterConnectionConfig,
        IMasterJobsRepository masterJobsRepository,
        IJobMasterLogger logger,
        IClusterStorageExceptionClassifier exceptionClassifier) : base(clusterConnectionConfig)
    {
        this.masterJobsRepository = masterJobsRepository;
        this.logger = logger;
        this.exceptionClassifier = exceptionClassifier;
        this.operationThrottler = OperationThrottlerSettingsFactory.GetMasterThrottler(clusterConnectionConfig.ClusterId);
    }

    public async Task AddAsync(JobRecord jobRaw)
    {
        await operationThrottler.ExecAsync(async () =>
        {
            try
            {
                await masterJobsRepository.AddAsync(jobRaw);
            }
            catch (Exception ex) when (exceptionClassifier.Classify(ex) == StorageErrorKind.DuplicateKey)
            {
                throw;
            }
            catch (Exception ex)
            {
                if (await this.masterJobsRepository.ExistsAsync(jobRaw.Id))
                {
                    throw new StorageDuplicateException(jobRaw.Id, "Job", ex);
                }
                
                throw;
            }
        });
    }

    public void Add(JobRecord jobRaw)
    {
        operationThrottler.Exec(() =>
        {
            try
            {
                masterJobsRepository.Add(jobRaw);
            }
            catch (Exception ex)
            {
                if (this.masterJobsRepository.Exists(jobRaw.Id))
                {
                    throw new StorageDuplicateException(jobRaw.Id, "Job", ex);
                }
                
                throw;
            }
        });
    }

    public async Task<IDictionary<BulkInsertStatus, IList<Guid>>> BulkInsertIfNotExistsAsync(IList<JobRecord> jobs)
    {
        if (jobs.Count == 0)
        {
            return new Dictionary<BulkInsertStatus, IList<Guid>>
            {
                [BulkInsertStatus.Inserted] = new List<Guid>(),
                [BulkInsertStatus.AlreadyInserted] = new List<Guid>(),
                [BulkInsertStatus.Unknown] = new List<Guid>(),
            };
        }

        return await operationThrottler.ExecAsync(() => DoBulkInsertIfNotExistsAsync(jobs));
    }

    public async Task<IList<Guid>> QueryExistingIdsAsync(IList<Guid> jobIds)
    {
        if (jobIds.Count == 0) return new List<Guid>();
        return await operationThrottler.ExecAsync(() => masterJobsRepository.QueryExistingIdsAsync(jobIds));
    }

    public async Task UpdateAsync(JobRecord jobRaw, JobExecutionRecord? addJobExecution = null, OperationThrottler? throttler = null)
    {
        ValidateJobExecutionOutcome(jobRaw, addJobExecution);

        try
        {
            await (throttler ?? operationThrottler).ExecAsync(() => masterJobsRepository.UpdateAsync(jobRaw, addJobExecution));
        }
        catch (Exception e) when (exceptionClassifier.Classify(e) == StorageErrorKind.VersionConflict)
        {
            this.logger.Error("Job version conflict", JobMasterLogCategory.Job, jobRaw.Id, e);
            throw;
        }
    }

    public void Update(JobRecord jobRaw, JobExecutionRecord? addJobExecution = null, OperationThrottler? throttler = null)
    {
        ValidateJobExecutionOutcome(jobRaw, addJobExecution);

        try
        {
            (throttler ?? operationThrottler).Exec(() => masterJobsRepository.Update(jobRaw, addJobExecution));
        }
        catch (Exception e) when (exceptionClassifier.Classify(e) == StorageErrorKind.VersionConflict)
        {
            this.logger.Error("Job version conflict", JobMasterLogCategory.Job, jobRaw.Id, e);
            throw;
        }
    }

    public Task AddJobExecutionAsync(JobExecutionRecord jobExecution)
    {
        jobExecution.EnsureFinalized();
        return operationThrottler.ExecAsync(() => masterJobsRepository.AddJobExecutionAsync(jobExecution));
    }

    public Task<IList<JobExecutionRecord>> QueryJobExecutionsAsync(Guid jobId)
    {
        return operationThrottler.ExecAsync(() => masterJobsRepository.QueryJobExecutionsAsync(jobId));
    }

    public async Task<IList<JobRecord>> AcquireAndFetchAsync(JobQueryCriteria queryCriteria, DateTime expiresAtUtc)
    {
        var partitionLockId = JobMasterRandomUtil.NewGuid7();
        try
        {
            return await acquireOperationThrottler.ExecAsync(() => masterJobsRepository.AcquireAndFetchAsync(queryCriteria, partitionLockId, expiresAtUtc));
        }
        catch (Exception ex) when (exceptionClassifier.Classify(ex) == StorageErrorKind.Deadlock)
        {
            // A deadlock here means the claim transaction was rolled back before it committed any
            // row locks, so no job was actually acquired under partitionLockId -- functionally
            // identical to a tick that simply found nothing to claim. Returning empty instead of
            // propagating lets the caller's normal poll-and-retry-next-tick behavior handle it,
            // rather than surfacing an exception for an outcome the system already treats as routine.
            return Array.Empty<JobRecord>();
        }
    }

    public IList<JobRecord> Query(JobQueryCriteria queryCriteria)
    {
        return operationThrottler.Exec(() => masterJobsRepository.Query(queryCriteria));
    }

    public Task<IList<JobRecord>> QueryAsync(JobQueryCriteria queryCriteria)
    {
        return operationThrottler.ExecAsync(() => masterJobsRepository.QueryAsync(queryCriteria));
    }
    
    public long Count(JobQueryCriteria queryCriteria)
    {
        return operationThrottler.Exec(() => masterJobsRepository.Count(queryCriteria));
    }

    public Task<JobProbeResult> ProbeForAcquireAsync(JobQueryCriteria queryCriteria)
    {
        return operationThrottler.ExecAsync(() => masterJobsRepository.ProbeForAcquireAsync(queryCriteria));
    }

    public JobRecord? Get(Guid jobId)
    {
        return operationThrottler.Exec(() => masterJobsRepository.Get(jobId));
    }

    public Task<JobRecord?> GetAsync(Guid jobId)
    {
        return operationThrottler.ExecAsync(() => masterJobsRepository.GetAsync(jobId));
    }

    public bool CheckVersion(Guid jobId, string? expectedVersion)
    {
        if (expectedVersion is null)
        {
            return false;
        }
        
        var job = operationThrottler.Exec(() => masterJobsRepository.Get(jobId));
        if (job == null)
        {
            return false;
        }
        
        return job.Version == expectedVersion;
    }
    
    public async Task<bool> CheckVersionAsync(Guid jobId, string? expectedVersion)
    {
        if (expectedVersion is null)
        {
            return false;
        }
        
        var job = await operationThrottler.ExecAsync(() => masterJobsRepository.GetAsync(jobId));
        if (job == null)
        {
            return false;
        }
        
        return job.Version == expectedVersion;
    }

    public OperationThrottler AcquireThrottler => acquireOperationThrottler;

    public async Task BulkUpdateAsync(BulkJobUpdateRequest request, OperationThrottler? throttler = null)
    {
        if (request.JobIds.Count == 0 || request.Set.Count == 0) return;
        await (throttler ?? operationThrottler).ExecAsync(() => masterJobsRepository.BulkUpdateAsync(request));
    }

    public async Task<IList<JobRecord>> BulkUpdateAsync(IList<JobRecord> jobs, OperationThrottler? throttler = null)
    {
        if (jobs.Count == 0) return Array.Empty<JobRecord>();
        return await (throttler ?? operationThrottler).ExecAsync(() => masterJobsRepository.BulkUpdateAsync(jobs));
    }

    private async Task<IDictionary<BulkInsertStatus, IList<Guid>>> DoBulkInsertIfNotExistsAsync(IList<JobRecord> jobs)
    {
        var distinctJobs = jobs.DistinctBy(j => j.Id).ToList();
        var insertedJobIds  = await masterJobsRepository.BulkInsertIfNotExistsAsync(distinctJobs, Array.Empty<JobExecutionRecord>());

        var notInsertedIds = distinctJobs.Where(x => !insertedJobIds.Contains(x.Id)).Select(x => x.Id).ToList();
        var existingIds = notInsertedIds.Count > 0
            ? await masterJobsRepository.QueryExistingIdsAsync(notInsertedIds)
            : new List<Guid>();

        var unknownIds = notInsertedIds.Where(id => !existingIds.Contains(id)).ToList();
        if (unknownIds.Count > 0)
        {
            logger.Warn($"{unknownIds.Count} job(s) not confirmed on master after bulk insert: {string.Join(", ", unknownIds.Select(id => id.ToBase64()))}", JobMasterLogCategory.Job);
        }

        return new Dictionary<BulkInsertStatus, IList<Guid>>
        {
            [BulkInsertStatus.Inserted] = insertedJobIds.ToList(),
            [BulkInsertStatus.AlreadyInserted] = notInsertedIds.Where(id => existingIds.Contains(id)).ToList(),
            [BulkInsertStatus.Unknown] = unknownIds,
        };
    }

    private static void ValidateJobExecutionOutcome(JobRecord jobRaw, JobExecutionRecord? addJobExecution)
    {
        if (jobRaw.Status == JobRecordStatus.Succeeded &&
            addJobExecution != null &&
            addJobExecution.Outcome != JobExecutionOutcome.Succeeded)
        {
            throw new ArgumentException("Job execution outcome must be succeeded when job status is succeeded.");
        }
        
        
        if (jobRaw.Status == JobRecordStatus.Failed &&
            addJobExecution != null &&
            addJobExecution.Outcome != JobExecutionOutcome.Failed)
        {
            throw new ArgumentException("Job execution outcome must be failed when job status is failed.");
        }
        
        addJobExecution?.EnsureFinalized();
    }
}
