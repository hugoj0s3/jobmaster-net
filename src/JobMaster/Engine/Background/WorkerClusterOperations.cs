using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Engine.Models;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Background;

internal class WorkerClusterOperations : JobMasterClusterAwareComponent, IWorkerClusterOperations
{
    // The process's runtime; given in tests. Read when needed: the operations are created before it starts.
    private readonly IJobMasterRuntime? runtime;
    private IJobMasterRuntime Runtime => runtime ?? JobMasterRuntimeSingleton.Instance;

    private readonly IAgentJobsDispatcherService agentJobsDispatcherService;
    private readonly IMasterJobsService masterJobsService;
    private readonly IMasterDistributedLockerService masterDistributedLockerService;
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IMasterAgentWorkersService masterAgentWorkersService = null!;
    private readonly IMasterRecurringSchedulesService masterRecurringSchedulesService = null!;
    private readonly IJobMasterLogger logger = null!;
    private readonly IClusterStorageExceptionClassifier exceptionClassifier;
    private readonly JobMasterLockKeys lockKeys = null!;

    public WorkerClusterOperations(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IAgentJobsDispatcherService agentJobsDispatcherService,
        IMasterJobsService masterJobsService,
        IMasterDistributedLockerService masterDistributedLockerService,
        IMasterBucketsService masterBucketsService,
        IMasterAgentWorkersService masterAgentWorkersService,
        IMasterRecurringSchedulesService masterRecurringSchedulesService,
        IJobMasterLogger logger,
        IClusterStorageExceptionClassifier exceptionClassifier,
        IJobMasterRuntime? runtime = null) : base(clusterConnConfig)
    {
        this.runtime = runtime;
        this.agentJobsDispatcherService = agentJobsDispatcherService;
        this.masterJobsService = masterJobsService;
        this.masterDistributedLockerService = masterDistributedLockerService;
        this.masterBucketsService = masterBucketsService;
        this.masterAgentWorkersService = masterAgentWorkersService;
        this.masterRecurringSchedulesService = masterRecurringSchedulesService;
        this.logger = logger;
        this.exceptionClassifier = exceptionClassifier;
        this.lockKeys = JobMasterLockKeys.For(clusterConnConfig.ClusterId);
    }

    // Same-worker short-circuit still happens per job (cheap, in-memory), but everything that needs
    // an actual agent-DB write is collected and sent through BulkPushForProcessingAsync in one call
    // instead of one dispatch call per job. Caller passes one bucket's jobs at a time -- grouping by
    // bucket and partitioning happen in AssignJobsToBucketsRunner, so a failure here only holds back
    // this one partition instead of the whole tick's batch.
    public async Task BulkDispatchJobsToBucketAsync(BucketRecord bucket, IList<JobRecord> jobs)
    {
        var toBulkDispatch = new List<JobRecord>();

        // The bucket's engine can be on another worker of this process (bucket ids are unique runtime-wide, they
        // include the cluster id): short-circuit into it too, saving the publish round-trip.
        var engine = Runtime.GetAllWorkers()
            .Select(w => w.GetEngine(bucket.Id))
            .FirstOrDefault(e => e is not null);

        foreach (var jobRaw in jobs)
        {
            if (jobRaw.Status != JobRecordStatus.InBucket)
            {
                // Skip, don't throw: this job is one of a whole partition batched into this call,
                // and its bad status isn't the other jobs' problem -- throwing here would abort
                // dispatch for the rest of a perfectly fine partition. Left untouched (not held on
                // master) since we don't know what state it's legitimately in.
                logger.Error($"Job {jobRaw.Id.ToBase64()} is not in bucket, skipping dispatch. Status: {jobRaw.Status}", JobMasterLogCategory.Job, jobRaw.Id);
                continue;
            }

            try
            {
                if (engine != null &&
                    jobRaw.IsWithinOnboardingWindow() &&
                    engine.HasOnBoardingAvailability())
                {
                    var result = await engine.TryOnBoardingJobAsync(jobRaw, forceIfNoCapacity: true);
                    if (result == OnBoardingResult.Accepted)
                    {
                        logger.Debug($"Short-circuit: Injecting job {jobRaw.Id.ToBase64()} directly into engine for bucket {bucket.Id}", JobMasterLogCategory.Job, jobRaw.Id);
                        continue;
                    }

                    if (result == OnBoardingResult.MovedToMaster)
                    {
                        logger.Warn($"Short-circuit failed, moved to master. JobId={jobRaw.Id.ToBase64()}", JobMasterLogCategory.Job, jobRaw.Id);
                        continue;
                    }

                    if (result == OnBoardingResult.Cancelled)
                    {
                        logger.Warn($"Short-circuit failed: job or recurring schedule was cancelled. JobId={jobRaw.Id.ToBase64()}", JobMasterLogCategory.Job, jobRaw.Id);
                        continue;
                    }

                    logger.Error($"Short-circuit failed unexpected result: {result}", JobMasterLogCategory.Job, jobRaw.Id);
                    jobRaw.MarkAsHeldOnMaster();
                    await masterJobsService.UpdateAsync(jobRaw);
                    continue;
                }

                toBulkDispatch.Add(jobRaw);
            }
            catch (Exception ex)
            {
                logger.Error($"Failed short-circuit attempt for job {jobRaw.Id.ToBase64()}, holding on master.", JobMasterLogCategory.Job, jobRaw.Id, exception: ex);
                jobRaw.MarkAsHeldOnMaster();
                await masterJobsService.UpdateAsync(jobRaw);
            }
        }

        if (toBulkDispatch.Count == 0)
        {
            return;
        }

        try
        {
            await agentJobsDispatcherService.BulkPushForProcessingAsync(bucket.GetAgentConnectionId(), bucket.Id, toBulkDispatch);
        }
        catch (Exception ex)
        {
            logger.Error($"Failed to bulk dispatch {toBulkDispatch.Count} jobs to bucket {bucket.Id}.", JobMasterLogCategory.Job, toBulkDispatch[0].Id, exception: ex);
            // The caller partitioned by the agent's batch size; master's can be smaller (e.g. NATS agents).
            var idsToHeldOnMaster = toBulkDispatch.Select(x => x.Id).ToList();
            var maxBatchSize = OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(ClusterConnConfig.ClusterId);
            foreach (var partition in idsToHeldOnMaster.Partition(maxBatchSize))
            {
                await masterJobsService.BulkUpdateAsync(BulkJobUpdateRequests.HeldOnMaster(partition.ToList()), masterJobsService.AcquireThrottler);
            }
            throw;
        }
    }

    public void MarkAsHeldOnMaster(Guid jobId)
    {
        var job = masterJobsService.Get(jobId);
        if (job is null)
        {
            return;
        }

        job.MarkAsHeldOnMaster();
        masterJobsService.Update(job);
    }

    public void CancelJob(Guid jobId)
    {
        var job = masterJobsService.Get(jobId);

        if (job?.TryToCancel() == true)
        {
            masterJobsService.Update(job);
        }
    }

    public void Upsert(JobRecord jobRawModel)
    {
        if (jobRawModel.Version is null)
        {
            this.masterJobsService.Add(jobRawModel);
            return;
        }
        
        if (ExistsJob(jobRawModel.Id))
        {
            this.masterJobsService.Update(jobRawModel);
            return;
        }

        try
        {
            this.masterJobsService.Add(jobRawModel);
        }
        catch (Exception e) when (exceptionClassifier.Classify(e) == StorageErrorKind.DuplicateKey)
        {
            logger.Error($"Job was added by another process or thread. JobId={jobRawModel.Id.ToBase64()}", JobMasterLogCategory.Job, jobRawModel.Id, exception: e);
        }
    }

    public async Task UpsertAsync(JobRecord jobRawModel)
    {
        if (jobRawModel.Version is null)
        {
            await masterJobsService.AddAsync(jobRawModel);
            return;
        }

        if (await ExistsJobAsync(jobRawModel.Id))
        {
            await this.masterJobsService.UpdateAsync(jobRawModel);
            return;
        }
        
        try
        {
            await this.masterJobsService.AddAsync(jobRawModel);
        }
        catch (Exception e) when (exceptionClassifier.Classify(e) == StorageErrorKind.DuplicateKey)
        {
            logger.Error($"Job was added by another process or thread. JobId={jobRawModel.Id.ToBase64()}", JobMasterLogCategory.Job, jobRawModel.Id, exception: e);
        }
    }
    public void Update(JobRecord jobRawModel, JobExecutionRecord? jobExecution = null, OperationThrottler? throttler = null)
    {
        masterJobsService.Update(jobRawModel, jobExecution, throttler);
    }

    public async Task UpdateAsync(JobRecord jobRawModel, JobExecutionRecord? jobExecution = null, OperationThrottler? throttler = null)
    {
        await masterJobsService.UpdateAsync(jobRawModel, jobExecution, throttler);
    }

    public Task AddJobExecutionAsync(JobExecutionRecord jobExecution)
    {
        return masterJobsService.AddJobExecutionAsync(jobExecution);
    }

    public void Upsert(RecurringScheduleRecord recurringScheduleRawModel)
    {
        if (recurringScheduleRawModel.Version is null)
        {
            this.masterRecurringSchedulesService.Add(recurringScheduleRawModel);
            return;
        }
        
        if (ExistsRecurringSchedule(recurringScheduleRawModel.Id))
        {
            this.masterRecurringSchedulesService.Update(recurringScheduleRawModel);
            return;
        }

        try
        {
            this.masterRecurringSchedulesService.Add(recurringScheduleRawModel);
        }
        catch (Exception e) when (exceptionClassifier.Classify(e) == StorageErrorKind.DuplicateKey)
        {
            logger.Error($"Recurring schedule was added by another process or thread. Id={recurringScheduleRawModel.Id.ToBase64()}", JobMasterLogCategory.RecurringSchedule, recurringScheduleRawModel.Id, exception: e);
        }
    }

    public async Task MarkBucketAsLostAsync(BucketRecord bucket)
    {
        var lockToken = this.masterDistributedLockerService.TryLock(lockKeys.BucketLock(bucket.Id), TimeSpan.FromSeconds(10));
        if (lockToken == null)
        {
            logger.Debug($"MarkBucketAsLostAsync: failed to acquire lock for bucket {bucket.Id}", JobMasterLogCategory.Bucket, bucket.Id);
            return;
        }

        try
        {
            bucket.MarkAsLost();
            await masterBucketsService.UpdateAsync(bucket);
        }
        finally
        {
            masterDistributedLockerService.ReleaseLock(lockKeys.BucketLock(bucket.Id), lockToken);
        }
    }

    public async Task MarkBucketAsLostAsync(string bucketId)
    {
        // Fresh, uncached read -- not masterBucketsService.Get(bucketId, allowedDiscrepancy), which
        // can silently return a stale cached snapshot never invalidated for this specific bucket,
        // causing MarkAsLost() to be applied to (and re-written from) stale data or skipped
        // entirely if the cache is out of sync. Same rationale as MarkBucketAsLostIfNotDrainingAsync
        // below.
        var bucket = await masterBucketsService.GetFreshAsync(bucketId);
        if (bucket is null)
        {
            return;
        }

        await MarkBucketAsLostAsync(bucket);
    }

    public async Task MarkBucketAsLostIfNotDrainingAsync(string bucketId)
    {
       var bucket = masterBucketsService.Get(bucketId);
       if (bucket is null || IsExemptFromLostMarking(bucket.Status))
       {
           return;
       }

       var lockToken = masterDistributedLockerService.TryLock(lockKeys.BucketLock(bucketId), TimeSpan.FromSeconds(10));
       if (lockToken == null)
       {
           return;
       }

       try
       {
           // Re-check under the lock with an uncached read: the bucket may have moved into an
           // exempt status (e.g. picked up for draining, or already finished draining) since the
           // check above, and the cache could still be serving that now-stale snapshot.
           bucket = await masterBucketsService.GetFreshAsync(bucketId);
           if (bucket is null || IsExemptFromLostMarking(bucket.Status))
           {
               return;
           }

           bucket.MarkAsLost();
           await masterBucketsService.UpdateAsync(bucket);
       }
       finally
       {
           masterDistributedLockerService.ReleaseLock(lockKeys.BucketLock(bucketId), lockToken);
       }
    }

    private static bool IsExemptFromLostMarking(BucketRecordStatus status) =>
        status is BucketRecordStatus.Draining or BucketRecordStatus.ReadyToDrain or BucketRecordStatus.Lost or BucketRecordStatus.ReadyToDelete;

    public async Task MarkBucketAsReadyToDeleteAsync(string bucketId)
    {
        var bucket = masterBucketsService.Get(bucketId);
        if (bucket is null)
        {
            return;
        }

        bucket.ReadyToDelete();
        await masterBucketsService.UpdateAsync(bucket);
    }

    public async Task MarkBucketAsReadyToDrainAsync(string bucketId)
    {
        var bucket = masterBucketsService.Get(bucketId);
        if (bucket is null)
        {
            return;
        }

        if (!bucket.ReadyToDrainFromCompleting())
        {
            logger.Debug($"MarkBucketAsReadyToDrainAsync: skipped — bucket {bucketId} is not in a valid state for this transition. Status={bucket.Status}", JobMasterLogCategory.Bucket, bucketId);
            return;
        }

        await masterBucketsService.UpdateAsync(bucket);
    }

    public async Task<int> CountActiveCoordinatorWorkersAsync()
    {
        var workers = await masterAgentWorkersService.QueryWorkersAsync();
        return workers.Count(x => x.IsAlive() && x.Mode.IsFullOr(AgentWorkerMode.Coordinator));
    }
    
    public async Task<int> CountWorkersAsync()
    {
        var workers = await masterAgentWorkersService.QueryWorkersAsync();
        return workers.Count(x => x.IsAlive());
    }

    public async Task ExecWithRetryAsync(Action<IWorkerClusterOperations> func, int maxRetries = 5, int millisecondsToDelay = 200)
    {
        if (func is null) throw new ArgumentNullException(nameof(func));
        if (maxRetries < 1) throw new ArgumentOutOfRangeException(nameof(maxRetries), maxRetries, "maxRetries must be >= 1");

        var attempt = 1;
        while (true)
        {
            try
            {
                func.Invoke(this);
                return;
            }
            catch (Exception e)
            {
                if (IsDuplicateOrVersionConflict(e))
                {
                    throw;
                }

                logger.Error($"ExecWithRetry failed on attempt {attempt}/{maxRetries}.", exception: e);
                if (attempt >= maxRetries)
                {
                    throw;
                }

                attempt++;

                if (JobMasterRandomUtil.GetBoolean(0.25))
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(millisecondsToDelay));
                }

                var jitter = CalcJitterOnExecWithRetry(attempt);
                await Task.Delay(TimeSpan.FromMilliseconds(jitter));
            }
        }
    }

    public async Task ExecWithRetryAsync(Func<IWorkerClusterOperations, Task> func, int maxRetries = 5, int millisecondsToDelay = 200)
    {
        if (func is null) throw new ArgumentNullException(nameof(func));
        if (maxRetries < 1) throw new ArgumentOutOfRangeException(nameof(maxRetries), maxRetries, "maxRetries must be >= 1");

        var attempt = 1;
        while (true)
        {
            try
            {
                await func.Invoke(this);
                return;
            }
            catch (Exception e)
            {
                if (IsDuplicateOrVersionConflict(e))
                {
                    throw;
                }

                logger.Error($"ExecWithRetry failed on attempt {attempt}/{maxRetries}.", exception: e);
                if (attempt >= maxRetries)
                {
                    throw;
                }

                attempt++;

                if (JobMasterRandomUtil.GetBoolean(0.25))
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(millisecondsToDelay));
                }

                var jitter = CalcJitterOnExecWithRetry(attempt);
                await Task.Delay(TimeSpan.FromMilliseconds(jitter));
            }
        }
    }

    public async Task<T> ExecWithRetryAsync<T>(Func<IWorkerClusterOperations, Task<T>> func, int maxRetries = 5, int millisecondsToDelay = 200)
    {
        if (func is null) throw new ArgumentNullException(nameof(func));
        if (maxRetries < 1) throw new ArgumentOutOfRangeException(nameof(maxRetries), maxRetries, "maxRetries must be >= 1");

        var attempt = 1;
        while (true)
        {
            try
            {
                return await func(this);
            }
            catch (Exception e)
            {
                if (IsDuplicateOrVersionConflict(e)) throw;

                logger.Error($"ExecWithRetry failed on attempt {attempt}/{maxRetries}.", exception: e);
                if (attempt >= maxRetries) throw;

                attempt++;
                if (JobMasterRandomUtil.GetBoolean(0.25))
                    await Task.Delay(TimeSpan.FromMilliseconds(millisecondsToDelay));

                var jitter = CalcJitterOnExecWithRetry(attempt);
                await Task.Delay(TimeSpan.FromMilliseconds(jitter));
            }
        }
    }

    public async Task BulkUpdateAsync(BulkJobUpdateRequest request)
    {
        await masterJobsService.BulkUpdateAsync(request);
    }

    public async Task<IList<JobRecord>> BulkUpdateAsync(IList<JobRecord> jobs)
    {
        var result = await masterJobsService.BulkUpdateAsync(jobs);
        return result;
    }

    public async Task AddAsync(JobRecord job)
    {
        await masterJobsService.AddAsync(job);
    }

    private bool ExistsJob(Guid jobId)
    {
        var job = masterJobsService.Get(jobId);
        return job != null;
    }
    
    private bool ExistsRecurringSchedule(Guid id)
    {
        var recurringSchedule = masterRecurringSchedulesService.Get(id);
        return recurringSchedule != null;
    }

    private async Task<bool> ExistsJobAsync(Guid jobId)
    {
        return await masterJobsService.GetAsync(jobId) != null;
    }

    // Not retried: another attempt would hit the same row or version.
    private bool IsDuplicateOrVersionConflict(Exception ex)
    {
        var kind = exceptionClassifier.Classify(ex);
        return kind is StorageErrorKind.DuplicateKey or StorageErrorKind.VersionConflict;
    }

    private static int CalcJitterOnExecWithRetry(int attempt)
    {
        var minJitter = 5 * attempt;
        var maxJitter = minJitter + 100;
        var jitter = JobMasterRandomUtil.GetInt(minJitter, maxJitter);
        return jitter;
    }
}
