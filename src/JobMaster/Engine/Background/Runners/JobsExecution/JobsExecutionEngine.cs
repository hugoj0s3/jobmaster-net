using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Services;
using System;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Cancellation;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Reflection;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using Microsoft.Extensions.DependencyInjection;
using JobMaster.Engine.Models;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Background.Runners.JobsExecution;

/// <summary>
/// Owns the full execution lifecycle of jobs assigned to a single bucket, from onboarding
/// through scheduling, execution, deadline enforcement, and drain.
///
/// <para><b>Onboarding</b> — <see cref="TryOnBoardingJobAsync"/> admits incoming jobs into
/// a staging list (<c>jobsToFlush</c>). Jobs for a bucket that isn't <see cref="BucketRecordStatus.Active"/>
/// are immediately redirected to master. Jobs present in <c>recentlyHeldOnMasterIdsGuard</c>
/// are skipped to prevent re-onboarding a job that was just moved to master, avoiding
/// version conflicts. The guard entry expires after <see cref="ErrorHoldDuration"/>.</para>
///
/// <para><b>Flush and scheduling</b> — on each pulse, <c>FlushToOnBoardingControlAsync</c>
/// bulk-persists the staging batch as <c>Onboarded</c> and pushes the jobs into
/// <see cref="OnBoardingControl"/>, which holds them in departure-time order until they
/// are ready to run. The flush runs every few seconds (random interval, see <c>NextFlushInterval</c>),
/// so a staged job that is already due and finds a free task queue slot skips it:
/// <c>EnqueueDueStagedJobsAsync</c> sends it straight to <see cref="TaskQueueControl"/> on the same pulse,
/// without the <c>Onboarded</c> save (<see cref="PreEnqueue"/> saves it as <c>Queued</c>).</para>
///
/// <para><b>Execution</b> — <see cref="EnqueueJobsAsync"/> dequeues ready jobs from
/// <see cref="OnBoardingControl"/> and submits them to <see cref="TaskQueueControl"/> for
/// concurrent execution. Each job runs through the full state machine: cluster-active guard
/// → recurring-schedule overlap lock → handler invocation → success / timeout / conflict /
/// error paths. On completion the runner re-acquires the engine lock before calling
/// <see cref="ITaskQueueControl{T}.StartQueuedTasksIfHasSlotAvailable"/>.</para>
///
/// <para><b>Deadline enforcement</b> — <see cref="CheckDeadlineJobsAsync"/> fires every
/// <see cref="JobMasterConstants.JobProcessDeadlineDefaultDuration"/>. It queries
/// deadline-exceeded jobs for this bucket, pre-excluding all IDs currently tracked by the
/// engine (staging, onboarding, task queue) so only genuinely untracked jobs are evaluated.
/// An in-loop safety guard handles any job that arrived in the engine between the exclusion
/// snapshot and the query response. Jobs that are lost (not tracked, bucket has capacity)
/// or in an invalid state are moved to <c>HeldOnMaster</c>. Jobs in a full bucket receive
/// a postpone whose duration is computed by <see cref="ComputePostponeTimeSpan"/>: average
/// running job timeout + <see cref="MinPostponeDuration"/> in normal mode, or
/// <see cref="MinPostponeDuration"/> alone when a recent pulse error is still within the
/// <see cref="ErrorHoldDuration"/> expiry window.</para>
///
/// <para><b>Completing drain</b> — when the bucket enters <see cref="BucketRecordStatus.Completing"/>,
/// <c>PullPendingJobsAsync</c> flushes pending jobs from <see cref="OnBoardingControl"/> and the waiting queue of
/// <see cref="TaskQueueControl"/>
/// back to master on each pulse. Once <see cref="IsIdle"/> confirms all four engine
/// components are empty (staging, onboarding, waiting, running), the bucket is transitioned
/// to <see cref="BucketRecordStatus.ReadyToDrain"/>.</para>
///
/// <para><b>Stop</b> — <see cref="FlushToMasterAsync"/> drains
/// <see cref="OnBoardingControl"/>, the waiting queue of <see cref="TaskQueueControl"/>,
/// and <c>jobsToFlush</c> back to master before the worker stops.</para>
///
/// <para><b>Abort</b> — <see cref="JobExecutionAborter"/>: each pulse runs its abort check, and
/// <c>ExecuteJobAsync</c> asks it whether a job's abort was confirmed. The engine only lends it <c>jobsToFlush</c>
/// (<c>IsFlushPending</c>, <c>RemoveFlushPending</c>).</para>
///
/// <para><b>Concurrency</b> — all engine state mutations are serialized through an external
/// engine lock held by the runner, ensuring pulse and onboarding never overlap. The internal
/// <c>jobsToFlushLock</c> additionally guards the staging list for the
/// <see cref="CountOnBoardingAvailability"/> check, which may be called from outside the
/// engine lock.</para>
/// </summary>
internal sealed class JobsExecutionEngine : IJobsExecutionEngine
{
    private readonly IJobMasterLogger logger;
    private readonly IClusterStorageExceptionClassifier exceptionClassifier;
    private readonly IMasterDistributedLockerService distributedLockerService;
    private readonly IJobMasterBackgroundAgentWorker backgroundAgentWorker;
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IMasterRecurringSchedulesService masterRecurringSchedulesService;
    private readonly IMasterClusterConfigurationService masterClusterConfigurationService;
    private readonly IMasterJobsService masterJobsService;
    private readonly JobRetryDecider retryDecider;

    private readonly JobExecutionAborter aborter;

    private readonly List<JobRecord> jobsToFlush = new();
    private readonly object jobsToFlushLock = new();
    private DateTime lastFlushedAtUtc = DateTime.MinValue;

    // Computed once per flush cycle (see NextFlushInterval), not re-rolled on every shouldFlush
    // check -- the old inline JobMasterRandomUtil.GetInt(5, 11) call was re-evaluated every single
    // tick, making the effective wait time memoryless-random instead of a stable, jittered target.
    private DateTime nextFlushAtUtc = DateTime.MinValue;

    // Tracks how many times each job has been re-queued after a failed flush (see
    // FlushToOnBoardingControlAsync's catch block). Caps the fast re-queue-and-retry-next-pulse path
    // at MaxFlushRequeueAttempts so a job that can never persist (not just transient contention)
    // doesn't loop forever -- once it hits the cap it's dropped from tracking here and falls back to
    // the slower CheckDeadlineJobsAsync "lost job" sweep, same as before this retry path existed.
    private const int MaxFlushRequeueAttempts = 20;
    private readonly Dictionary<Guid, int> flushRequeueAttemptCounts = new();

    private readonly JobMasterLockKeys lockKeys;
    private readonly string bucketId;
    private readonly JobPriority priority;
    
    private readonly SemaphoreSlim engineLock = new(1, 1);
    private static readonly OperationThrottler singleJobUpdateThrottler = new(5, 500);

    private int MasterMaxBatchSize => OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(backgroundAgentWorker.ClusterConnConfig.ClusterId);

    // The stop control of the execution runner that created this engine: the parent of its jobs' stop controls.
    private StopControl RunnerStopControl { get; }

    private JobMasterStopControlFactory StopControlFactory =>
        (backgroundAgentWorker.Runtime ?? throw new InvalidOperationException($"Engine for bucket {BucketId} has no runtime to get its jobs' stop controls from.")).StopControlFactory;

    public IOnBoardingControl<JobRecord> OnBoardingControl { get; }
    public ITaskQueueControl<JobRecord> TaskQueueControl { get; }

    public JobsExecutionEngine(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker,
        StopControl runnerStopControl,
        string bucketId,
        JobPriority priority)
    {
        this.backgroundAgentWorker = backgroundAgentWorker;
        this.RunnerStopControl = runnerStopControl;
        this.distributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        this.masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        this.masterRecurringSchedulesService = backgroundAgentWorker.GetClusterAwareService<IMasterRecurringSchedulesService>();
        this.masterClusterConfigurationService = backgroundAgentWorker.GetClusterAwareService<IMasterClusterConfigurationService>();
        this.masterJobsService = backgroundAgentWorker.GetClusterAwareService<IMasterJobsService>();
        this.logger = backgroundAgentWorker.GetClusterAwareService<IJobMasterLogger>();
        this.exceptionClassifier = backgroundAgentWorker.GetClusterAwareComponent<IClusterStorageExceptionClassifier>();
        this.retryDecider = new JobRetryDecider(backgroundAgentWorker.ClusterConnConfig.CastToEngineConfig(), backgroundAgentWorker.MainServiceProvider, logger, StopControlFactory);

        this.lockKeys = JobMasterLockKeys.For(backgroundAgentWorker.ClusterConnConfig.ClusterId);
        this.bucketId = bucketId;
        this.priority = priority;

        this.OnBoardingControl = new OnBoardingControl<JobRecord>(backgroundAgentWorker.BucketBufferSize);
        this.TaskQueueControl = TaskQueueControl<JobRecord>.Create(
            priority,
            factor: backgroundAgentWorker.ParallelismFactor,
            preEnqueueAction: this.PreEnqueue);

        this.aborter = new JobExecutionAborter(
            logger,
            backgroundAgentWorker.GetClusterAwareService<IMasterSignalService>(),
            masterJobsService,
            backgroundAgentWorker.WorkerClusterOperations,
            backgroundAgentWorker.ClusterConnConfig.ClusterId,
            bucketId,
            TaskQueueControl,
            OnBoardingControl,
            IsFlushPending,
            RemoveFlushPending);
    }

    public string BucketId => this.bucketId;
    public JobPriority Priority => this.priority;

    /// <inheritdoc/>
    public int CountOnBoardingAvailability()
    {
        lock (jobsToFlushLock)
        {
            return OnBoardingControl.CountAvailability() - jobsToFlush.Count;
        }
    }

    /// <inheritdoc/>
    public bool HasOnBoardingAvailability() => CountOnBoardingAvailability() > 0;

    /// <inheritdoc/>
    public async Task<OnBoardingResult> TryOnBoardingJobAsync(JobRecord payload, bool forceIfNoCapacity = false)
    {
        if (recentlyHeldOnMasterIdsGuard.ContainsKey(payload.Id) && 
            recentlyHeldOnMasterIdsGuard[payload.Id].Version == payload.Version)
        {
            return OnBoardingResult.MovedToMaster;
        }

        // Only an Active bucket takes new jobs: Completing sends them to master, and so does any later status or a
        // deleted bucket (a job onboarded then would sit here, since the engine no longer pulses).
        var bucket = masterBucketsService.Get(bucketId);
        if (bucket?.Status != BucketRecordStatus.Active)
        {
            payload.MarkAsHeldOnMaster();
            await this.UpdateSingleJobAsync(payload);
            return OnBoardingResult.MovedToMaster;
        }

        // For static recurring jobs only: hold on master if the schedule is currently idle.
        // Terminated/cancelled schedules are handled at execution time (see further below)
        // and in bulk by CancelJobsFromRecurScheduleInactiveOrCanceledRunner.
        if (payload.SourceId.HasValue && payload.TriggerSourceType == JobRecordTriggerSourceType.StaticRecurring)
        {
            var schedule = await masterRecurringSchedulesService.GetAsync(payload.SourceId.Value);
            if (schedule is not null &&
                !schedule.Status.IsFinalStatus() &&
                schedule.IsStaticIdle(JobMasterRuntimeSingleton.Instance?.StartingAt))
            {
                payload.MarkAsHeldOnMaster();
                await this.UpdateSingleJobAsync(payload);
                return OnBoardingResult.MovedToMaster;
            }
        }

        if (!payload.IsWithinOnboardingWindow())
        {
            return OnBoardingResult.TooEarly;
        }

        if (payload.ProcessDeadline is null || !payload.Status.IsPreExecutionBucketStatus())
        {
            logger.Error($"Onboarding rejected: job has no ProcessDeadline or is not in a pre-execution status. Status={payload.Status} ProcessDeadline={payload.ProcessDeadline:O}", JobMasterLogCategory.Job, payload.Id);
            return OnBoardingResult.Invalid;
        }

        // Authorize the job — add to the staging list for deadline refresh + ForcePush on next flush.
        lock (jobsToFlushLock)
        {
            var available = OnBoardingControl.CountAvailability() - jobsToFlush.Count;
            if (forceIfNoCapacity || available > 0)
            {
                jobsToFlush.Add(payload);
                logger.Debug($"OnBoarding authorized: JobId={payload.Id.ToBase64()} force={forceIfNoCapacity}");
                return OnBoardingResult.Accepted;
            }
        }

        logger.Debug($"OnBoarding deferred — staging buffer full: JobId={payload.Id.ToBase64()}");

        await Task.Delay(TimeSpan.FromMilliseconds(250));
        return OnBoardingResult.Busy;
    }

    /// <inheritdoc/>
    public async Task PulseAsync()
    {
        await engineLock.WaitAsync();
        try
        {
            await PulseInternalAsync();
        }
        catch
        {
            lastErrorAtUtc = DateTime.UtcNow;
            throw;
        }
        finally
        {
            engineLock.Release();
        }
    }

    private async Task PulseInternalAsync()
    {
        await aborter.AbortSignalsAsync();
        await FlushToOnBoardingControlAsync();
        TaskQueueControl.StartQueuedTasksIfHasSlotAvailable();

        var bucket = this.masterBucketsService.Get(bucketId!);
        if (bucket?.Status == BucketRecordStatus.Active || 
            bucket?.Status == BucketRecordStatus.Completing)
        {
            await CheckDeadlineJobsAsync();
        }
        
        if (bucket?.Status == BucketRecordStatus.Completing)
        {
            await PullPendingJobsAsync();

            if (IsIdle())
            {
                await backgroundAgentWorker.WorkerClusterOperations.MarkBucketAsReadyToDrainAsync(bucketId);
            }
        }

        if (TaskQueueControl.CountAvailability() <= 0)
        {
            return;
        }

        await EnqueueJobsAsync();

        if (bucket?.Status == BucketRecordStatus.Active)
        {
            await EnqueueDueStagedJobsAsync();
        }

        // After enqueuing, try to start any queued tasks immediately
        TaskQueueControl.StartQueuedTasksIfHasSlotAvailable();
    }

    /// <summary>
    /// Pre-enqueue hook called by <see cref="TaskQueueControl{T}"/> before a job is moved
    /// from the waiting queue into a running slot. Transitions the job to
    /// <see cref="JobStatus.Queued"/> and persists the state change.
    /// Returns <see langword="false"/> if the job was concurrently cancelled or claimed by
    /// another node, in which case the item is dropped from the queue.
    /// </summary>
    private bool PreEnqueue(JobRecord jobRawModel)
    {
        if (!jobRawModel.Status.IsPreExecutionBucketStatus())
        {
            logger.Error($"PreEnqueue rejected: job is not in a pre-execution status. Status={jobRawModel.Status}", JobMasterLogCategory.Job, jobRawModel.Id);
            return false;
        }

        var originalStatus = jobRawModel.Status;
        jobRawModel.Enqueue();
        try
        {
            this.UpdateSingleJob(jobRawModel);
            return true;
        }
        catch (Exception ex) when (exceptionClassifier.Classify(ex) == StorageErrorKind.VersionConflict)
        {
            jobRawModel.Status = originalStatus;

            var existingJob = masterJobsService.Get(jobRawModel.Id);
            if (existingJob?.Status.IsFinalStatus() == true)
            {
                // Cancelled, or aborted from its stored copy while it waited in onboarding.
                logger.Info($"Job {jobRawModel.Id.ToBase64()} ended ({existingJob.Status}) before being enqueued.", JobMasterLogCategory.Job, jobRawModel.Id);
                return false;
            }

            logger.Warn(
                $"PreEnqueue conflict: job is probably held on master or assigned to another bucket. " +
                $"DB=(status:{existingJob?.Status}, bucketId:{existingJob?.BucketId}) " +
                $"Local=(status:{jobRawModel.Status}, bucketId:{jobRawModel.BucketId}) " +
                $"JobId={jobRawModel.Id.ToBase64()} NextPlanExecutionAt={jobRawModel.NextPlanExecutionAt:O}",
                JobMasterLogCategory.Job, jobRawModel.Id);
            return false;
        }
    }

    /// <inheritdoc/>
    public async Task FlushToMasterAsync()
    {
        await engineLock.WaitAsync();
        try
        {
            // Collect onboarded jobs and waiting (not yet running) queued jobs.
            // Running jobs are managed by their own cancellation tokens and handle their own state.
            // Onboarded jobs already have ProcessDeadline = now, so HeldOnMasterDeadlineTimeoutJobsRunner
            // will recover them automatically — but we flush them here too for a faster handoff.
            var onBoardingJobs = OnBoardingControl.Shutdown();
            var waitingJobs = await TaskQueueControl.ShutdownAsync();

            List<JobRecord> bufferedJobs;
            lock (jobsToFlushLock)
            {
                bufferedJobs = onBoardingJobs.Concat(waitingJobs).Concat(jobsToFlush).ToList();
            }
        
            if (bufferedJobs.Count == 0)
            {
                this.logger.Info($"Flush complete for {BucketId}. No buffered jobs.");
                return;
            }

            foreach (var job in bufferedJobs)
            {
                job.MarkAsHeldOnMaster();
            }

            var partitions = bufferedJobs.Select(j => j.Id).ToList().Partition(MasterMaxBatchSize);
            foreach (var partition in partitions)
            {
                try
                {
                    await backgroundAgentWorker.WorkerClusterOperations
                        .ExecWithRetryAsync(o => o.BulkUpdateAsync(BulkJobUpdateRequests.HeldOnMaster(partition.ToList())));
                }
                catch (Exception ex)
                {
                    this.logger.Error($"Failed to flush jobs during shutdown for {BucketId}.", JobMasterLogCategory.Bucket, BucketId, ex);
                }
            }

            this.logger.Info($"Flush complete for {BucketId}. Flushed {bufferedJobs.Count} jobs.");
        } 
        finally
        {
            await aborter.AckAsync();
            engineLock.Release();
        }
    }

    /// <summary>
    /// Moves the current staging batch from <c>jobsToFlush</c> into <see cref="OnBoardingControl"/>.
    /// Each job is transitioned to <see cref="JobStatus.Onboarded"/> and persisted via
    /// a bulk update before being pushed. Only jobs returned by the bulk update (confirming
    /// successful persistence) are admitted to the onboarding queue.
    /// </summary>
    // 5000-15000ms, in 250ms steps. Computed once per flush cycle -- see nextFlushAtUtc. Widest
    // range tested (2026-09-05, 5 parallel cloud A/B trials of 8-12/5-15/10-15/5-10/12-15) won
    // clearly on both deadlock count and throughput -- with ~40 buckets (20 workers x 2 buckets)
    // each independently rolling a random next-flush time, a wider spread reduces the odds any two
    // land close enough together to collide on the shared job table (a birthday-paradox effect).
    private static TimeSpan NextFlushInterval() => TimeSpan.FromMilliseconds(JobMasterRandomUtil.GetInt(20, 61) * 250);

    // 50-250ms, in 25ms steps -- extra desynchronization specifically for the buffer-full trigger.
    // Buckets under similar sustained load tend to fill their buffer and hit this trigger together,
    // unlike the time-based trigger, which is already independently randomized per bucket via
    // nextFlushAtUtc.
    private static TimeSpan BufferFullJitter() => TimeSpan.FromMilliseconds(JobMasterRandomUtil.GetInt(2, 11) * 25);

    private async Task FlushToOnBoardingControlAsync()
    {
        List<JobRecord> batch;
        bool bufferWasFull;
        lock (jobsToFlushLock)
        {
            bufferWasFull = jobsToFlush.Count >= backgroundAgentWorker.BucketBufferSize;
            var shouldFlush = DateTime.UtcNow >= nextFlushAtUtc || bufferWasFull;

            if (!shouldFlush)
            {
                return;
            }

            if (jobsToFlush.Count == 0)
            {
                return;
            }

            lastFlushedAtUtc = DateTime.UtcNow;
            nextFlushAtUtc = lastFlushedAtUtc + NextFlushInterval();

            var take = Math.Min(jobsToFlush.Count, backgroundAgentWorker.BucketBufferSize);
            batch = jobsToFlush.GetRange(0, take);
            jobsToFlush.RemoveRange(0, take);
        }

        var bucket = this.masterBucketsService.Get(bucketId);
        
        await Task.Delay(TimeSpan.FromMilliseconds(100));

        if (bufferWasFull)
        {
            // Additional jitter when the bucket is full.
            await Task.Delay(BufferFullJitter());
        }

        bool hasFailed = false;

        if (bucket?.Status == BucketRecordStatus.Active)
        {
            foreach (var job in batch)
            {
                job.Onboard();
            }

            foreach (var partition in batch.Partition(MasterMaxBatchSize))
            {
                var partitionList = partition.ToList();

                IList<JobRecord> updated;
                try
                {
                    updated = await backgroundAgentWorker.WorkerClusterOperations.BulkUpdateAsync(partitionList);
                }
                catch (Exception e)
                {
                    RequeueAfterFlushFailure(partitionList, e);
                    // await Task.Delay(TimeSpan.FromMilliseconds(JobMasterRandomUtil.GetInt(1, 10) * 50));
                    hasFailed = true;
                    continue;
                }

                foreach (var job in updated)
                {
                    OnBoardingControl.Push(job, job.Id.ToString(), job.GetSafeNextPlanExecutionAt());
                    logger.Debug($"OnBoarding flushed: JobId={job.Id.ToBase64()}");
                    flushRequeueAttemptCounts.Remove(job.Id);
                }
            }
        }
        else
        {
            foreach (var partition in batch.Partition(MasterMaxBatchSize))
            {
                var partitionList = partition.ToList();
                var idsToHeld = partitionList.Select(x => x.Id).ToList();
                var heldOnMasterReq = BulkJobUpdateRequests.HeldOnMaster(idsToHeld);

                try
                {
                    await backgroundAgentWorker.WorkerClusterOperations.BulkUpdateAsync(heldOnMasterReq);
                }
                catch (Exception e)
                {
                    RequeueAfterFlushFailure(partitionList, e);
                    hasFailed = true;
                    continue;
                }

                foreach (var id in idsToHeld)
                {
                    flushRequeueAttemptCounts.Remove(id);
                }
            }
        }
        
        if (hasFailed)
        {
            lock (jobsToFlushLock)
            {
                JobMasterRandomUtil.Shuffle(jobsToFlush);    
            }
            
            await Task.Delay(TimeSpan.FromMilliseconds(JobMasterRandomUtil.GetInt(10, 21) * 100));
        }
    }

    /// <summary>
    /// Called from a failed flush partition's catch block. Logs the error and re-queues the
    /// partition into <see cref="jobsToFlush"/> so it retries on this bucket's next pulse, capped at
    /// <see cref="MaxFlushRequeueAttempts"/> attempts per job -- beyond that a job is dropped from
    /// this fast path and falls back to the slower <see cref="CheckDeadlineJobsAsync"/> "lost job"
    /// sweep instead of retrying forever.
    /// </summary>
    private void RequeueAfterFlushFailure(List<JobRecord> partitionList, Exception e)
    {
        logger.Error($"Flush failed for a partition of {partitionList.Count} job(s), re-queuing for retry on the next pulse.", JobMasterLogCategory.JobExecution, exception: e);

        var toRequeue = new List<JobRecord>(partitionList.Count);
        foreach (var job in partitionList)
        {
            var attempts = (flushRequeueAttemptCounts.TryGetValue(job.Id, out var priorAttempts) ? priorAttempts : 0) + 1;
            if (attempts > MaxFlushRequeueAttempts)
            {
                // A job that fails to persist MaxFlushRequeueAttempts times in a row is more likely
                // poisoned (always fails) than just unlucky contention -- stop re-queuing it here so
                // it can't loop forever, and let it fall back to the slower CheckDeadlineJobsAsync
                // sweep instead, same as before this path existed.
                logger.Warn($"Flush retry cap ({MaxFlushRequeueAttempts}) reached, dropping from fast re-queue path. JobId={job.Id.ToBase64()}", JobMasterLogCategory.JobExecution, job.Id);
                flushRequeueAttemptCounts.Remove(job.Id);
            }
            else
            {
                flushRequeueAttemptCounts[job.Id] = attempts;
                toRequeue.Add(job);
            }
        }

        if (toRequeue.Count > 0)
        {
            // Appended to the end, not inserted at the front -- inserting at 0 would put a failed
            // partition first in line for the very next flush, retrying straight back into
            // whatever contention just caused it to fail. Appending lets other (uncontended) jobs
            // flush first, giving the failed ones more natural spacing before their own retry.
            lock (jobsToFlushLock)
            {
                jobsToFlush.AddRange(toRequeue);
            }
        }
    }

    /// <summary>
    /// Dequeues jobs that have reached their departure time from <see cref="OnBoardingControl"/>
    /// and submits them to <see cref="TaskQueueControl{T}"/> for concurrent execution.
    /// Jobs that cannot be enqueued (queue at capacity) are pushed back to
    /// <see cref="OnBoardingControl"/> after a version check to confirm they are still valid.
    /// </summary>
    private async Task EnqueueJobsAsync()
    {
        var departureCapacity = TaskQueueControl.CountAvailability();
        var jobs = OnBoardingControl.GetReadyItems(DateTime.UtcNow, departureCapacity);

        foreach (var job in jobs)
        {
            if (TaskQueueControl.Contains(job.Id.ToString()))
            {
                logger.Debug($"JobId={job.Id.ToBase64()} already in TaskQueue");
                continue;
            }

            var taskQueueItem = CreateTaskQueueItem(job);
            var added = TaskQueueControl.Enqueue(taskQueueItem);
            if (!added)
            {
                // Linked to the runner's tokens: an item dropped here must release its registration.
                taskQueueItem.StopControl.Dispose();
                this.logger.Warn($"TaskQueue at limit for bucket {BucketId}. Re-balancing needed.", JobMasterLogCategory.Bucket, BucketId);

                if (!await this.masterJobsService.CheckVersionAsync(job.Id, job.Version))
                {
                    logger.Warn($"Job conflict detected — likely processed by another node or held on master. Excluded from queue. JobId={job.Id.ToBase64()} NextPlanExecutionAt={job.NextPlanExecutionAt:O}", JobMasterLogCategory.Job, job.Id);
                    continue;
                }

                OnBoardingControl.Push(job, job.Id.ToString(), job.GetSafeNextPlanExecutionAt());
            }
        }
    }

    /// <summary>
    /// Shortcut past the flush: staged jobs in <c>jobsToFlush</c> that are already due go straight
    /// to <see cref="TaskQueueControl"/> while it has free slots, instead of waiting for the next
    /// <see cref="FlushToOnBoardingControlAsync"/> (every 5 to 15 s). They skip the <c>Onboarded</c>
    /// save: <see cref="PreEnqueue"/> saves them as <c>Queued</c> with a versioned update, and drops
    /// a job that was cancelled or taken elsewhere. Jobs not due yet stay staged for the flush.
    /// Called for an <see cref="BucketRecordStatus.Active"/> bucket only.
    /// </summary>
    private async Task EnqueueDueStagedJobsAsync()
    {
        var capacity = TaskQueueControl.CountAvailability();
        if (capacity <= 0)
        {
            return;
        }

        List<JobRecord> dueJobs;
        lock (jobsToFlushLock)
        {
            if (jobsToFlush.Count == 0)
            {
                return;
            }

            var now = DateTime.UtcNow;
            dueJobs = jobsToFlush
                .Where(j => j.GetSafeNextPlanExecutionAt() <= now)
                .OrderBy(j => j.GetSafeNextPlanExecutionAt())
                .Take(capacity)
                .ToList();

            if (dueJobs.Count == 0)
            {
                return;
            }

            var dueIds = new HashSet<Guid>(dueJobs.Select(j => j.Id));
            jobsToFlush.RemoveAll(j => dueIds.Contains(j.Id));
        }

        List<JobRecord> backToStaging = new List<JobRecord>();
        foreach (var job in dueJobs)
        {
            // Left staging: a failed flush's retry count no longer applies.
            flushRequeueAttemptCounts.Remove(job.Id);

            if (TaskQueueControl.Contains(job.Id.ToString()))
            {
                logger.Debug($"JobId={job.Id.ToBase64()} already in TaskQueue");
                continue;
            }

            var taskQueueItem = CreateTaskQueueItem(job);
            if (TaskQueueControl.Enqueue(taskQueueItem))
            {
                continue;
            }

            // Linked to the runner's tokens: an item dropped here must release its registration.
            taskQueueItem.StopControl.Dispose();

            // Rejected because the queue filled up or is stopping, or because PreEnqueue found the job
            // cancelled or taken elsewhere: only the first ones go back to staging.
            if (!await this.masterJobsService.CheckVersionAsync(job.Id, job.Version))
            {
                logger.Warn($"Job conflict detected — likely processed by another node or held on master. Excluded from queue. JobId={job.Id.ToBase64()} NextPlanExecutionAt={job.NextPlanExecutionAt:O}", JobMasterLogCategory.Job, job.Id);
                continue;
            }

            backToStaging.Add(job);
        }

        if (backToStaging.Any())
        {
            // The next flush or pulse picks them up again.
            lock (jobsToFlushLock)
            {
                jobsToFlush.AddRange(backToStaging);
            }
        }
    }

    /// <summary>
    /// Builds the task queue item that runs <paramref name="job"/>: one DI scope per run, then
    /// <see cref="ExecuteJobAsync"/>, and on completion it starts the next queued task under the engine lock.
    /// </summary>
    private TaskQueueItem<JobRecord> CreateTaskQueueItem(JobRecord job)
    {
        var stopControl = StopControlFactory.ForTaskItem(this.RunnerStopControl);
        return new TaskQueueItem<JobRecord>(
            stopControl,
            job.Id.ToString(),
            job,
            job.Timeout,
            async token =>
            {
                try
                {
                    // One DI scope per job run, from the app's container (the handler and its dependencies).
                    AsyncServiceScope scope;
                    try
                    {
                        scope = backgroundAgentWorker.MainServiceProvider.CreateAsyncScope();
                    }
                    catch (ObjectDisposedException)
                    {
                        // The app is stopping (its container is already disposed): the job never started, so no failure.
                        logger.Warn("Job not started: the app's DI container is disposed (app stopping). Back on master.",
                            JobMasterLogCategory.Job, job.Id);
                        job.MarkAsHeldOnMaster();
                        await this.UpdateSingleJobAsync(job);
                        return;
                    }

                    await using (scope)
                    {
                        await this.ExecuteJobAsync(job, scope, stopControl);
                    }
                }
                finally
                {
                    var acquired = await engineLock.WaitAsync(TimeSpan.FromSeconds(1), token);
                    if (acquired)
                    {
                        TaskQueueControl.StartQueuedTasksIfHasSlotAvailable();
                        engineLock.Release();
                    }
                }
            });
    }

    private const int PostponeFactor = 4;
    private static readonly TimeSpan MinPostponeDuration =
        TimeSpan.FromTicks(JobMasterConstants.JobProcessDeadlineDefaultDuration.Ticks / PostponeFactor);
    private static readonly TimeSpan ErrorHoldDuration =
        TimeSpan.FromTicks(JobMasterConstants.JobProcessDeadlineDefaultDuration.Ticks * PostponeFactor);

    private static readonly TimeSpan ReVerifyDuration =
        TimeSpan.FromTicks(JobMasterConstants.JobProcessDeadlineDefaultDuration.Ticks * 2);

    private readonly HashSet<Guid> firstPostponedIds = new();
    private DateTime lastDeadlineCheckAtUtc = DateTime.MinValue;
    private readonly Dictionary<Guid, RecentlyHeldOnMaster> recentlyHeldOnMasterIdsGuard = new();
    private DateTime lastErrorAtUtc = DateTime.MinValue;
    private async Task CheckDeadlineJobsAsync()
    {
        var nowUtc = DateTime.UtcNow;
        if (nowUtc - lastDeadlineCheckAtUtc < JobMasterConstants.JobProcessDeadlineDefaultDuration)
            return;
        lastDeadlineCheckAtUtc = nowUtc;
        
        recentlyHeldOnMasterIdsGuard
            .Where(kv => kv.Value.ExpiresAt <= nowUtc)
            .Select(kv => kv.Key).ToList()
            .ForEach(id => recentlyHeldOnMasterIdsGuard.Remove(id));
        
        List<Guid> idsToExclude;
        lock (jobsToFlushLock)
        {
            idsToExclude = jobsToFlush
                .Select(j => j.Id)
                .Concat(OnBoardingControl.GetIds().Select(Guid.Parse))
                .Concat(TaskQueueControl.GetIds().Select(Guid.Parse))
                .Distinct()
                .ToList();
        }

        var jobs = await masterJobsService.QueryAsync(new JobQueryCriteria
        {
            BucketId = bucketId,
            ProcessDeadlineTo = nowUtc,
            CountLimit = backgroundAgentWorker.BucketBufferSize,
            SortBy = new SortByCriteria()
            {
                Ascending = true,
                Property = nameof(JobRecord.ProcessDeadline),
            },
            ExcludeJobIds = idsToExclude,
        });

        // Clean up IDs that are no longer deadline-exceeded (successfully processed between checks)
        var currentJobIds = jobs.Select(j => j.Id).ToList();
        firstPostponedIds.RemoveWhere(id => !currentJobIds.Contains(id));

        if (jobs.Count == 0)
            return;

        var toHoldOnMaster = new List<JobRecord>();
        var postponedJobs = new List<JobRecord>();

        var bucket = masterBucketsService.Get(bucketId);

        foreach (var job in jobs)
        {
            if (!job.Status.IsBucketStatus())
            {
                logger.Error($"Deadline check: job is in an unexpected status (not a bucket status). Holding on master. Status={job.Status}", JobMasterLogCategory.Job, job.Id);
                toHoldOnMaster.Add(job);
            }
            else
            {
                if (TaskQueueControl.Contains(job.Id.ToString()) ||
                    OnBoardingControl.Contains(job.Id.ToString()) ||
                    IsFlushPending(job.Id))
                {
                    continue;
                }

                if (bucket?.Status != BucketRecordStatus.Active)
                {
                    toHoldOnMaster.Add(job);
                    continue;
                }

                // If the Job is not InBucket it should be on TaskQueueControl or OnBoardingControl list.
                // So it is in invalid state, need to held on master. probably error happened before.
                if (job.Status != JobRecordStatus.InBucket)
                {
                    toHoldOnMaster.Add(job);
                    continue;
                }
                
                if (firstPostponedIds.Remove(job.Id))
                {
                    toHoldOnMaster.Add(job);
                    continue;
                }

                // Has capacity but job is not tracked → error condition (job lost from engine)
                // No capacity → bucket is busy → safe to postpone
                if (TaskQueueControl.CountAvailability() > 0 || CountOnBoardingAvailability() > 0)
                {
                    toHoldOnMaster.Add(job);
                    continue;
                }

                postponedJobs.Add(job);
            }
        }

        var postponeTimeSpan = ComputePostponeTimeSpan();
        foreach (var job in postponedJobs)
        {
            job.RefreshDeadline(postponeTimeSpan);
        }

        foreach (var partition
                 in postponedJobs.Partition(MasterMaxBatchSize))
        {
            await backgroundAgentWorker.WorkerClusterOperations
                .ExecWithRetryAsync(o => o.BulkUpdateAsync(partition.ToList()));

            foreach (var job in partition)
            {
                firstPostponedIds.Add(job.Id);
            }
        }

        foreach (var job in toHoldOnMaster)
        {
            job.MarkAsHeldOnMaster();
        }

        foreach (var partition in toHoldOnMaster.ToList()
                     .Partition(MasterMaxBatchSize))
        {
            var partitionIds =  partition.Select(j => j.Id).ToList();
            await backgroundAgentWorker.WorkerClusterOperations
                .ExecWithRetryAsync(o => o.BulkUpdateAsync(
                    BulkJobUpdateRequests.HeldOnMaster(partitionIds)));
            
            foreach (var job in partition)
            {
                recentlyHeldOnMasterIdsGuard[job.Id] = new RecentlyHeldOnMaster()
                {
                    JobId = job.Id,
                    Version = job.Version,
                    ExpiresAt = DateTime.UtcNow.Add(ErrorHoldDuration),
                };
            }
        }

        if (toHoldOnMaster.Count > 0)
        {
            logger.Warn(
                $"CheckDeadlineJobsAsync: Moved {toHoldOnMaster.Count} deadline-exceeded jobs to master. " +
                $"BucketId={bucketId} JobIds={string.Join(", ", toHoldOnMaster.Select(j => j.Id.ToBase64()).Take(10))}",
                JobMasterLogCategory.Bucket, bucketId);
        } 
    }

    /// <summary>
    /// Drains pending (not-yet-executing) jobs from <see cref="OnBoardingControl"/> and the waiting queue of
    /// <see cref="TaskQueueControl"/> back to the master when the bucket is in <see cref="BucketRecordStatus.Completing"/> state,
    /// in versioned bulk saves. A job that changed on master meanwhile (e.g. taken by a recovery runner after the bucket
    /// was lost) isn't saved; one whose save failed is recovered by the deadline runner.
    /// </summary>
    private async Task PullPendingJobsAsync()
    {
        // Onboarding and the task queue's waiting jobs: none has started, so another worker runs them. The running ones
        // finish here.
        var onBoardingJobs = OnBoardingControl.PullPending(this.backgroundAgentWorker.BucketBufferSize);
        var waitingJobs = TaskQueueControl.PullWaiting(this.backgroundAgentWorker.BucketBufferSize);
        var pendingJobs = onBoardingJobs.Concat(waitingJobs).ToList();
        if (pendingJobs.Count == 0)
        {
            return;
        }

        foreach (var job in pendingJobs)
        {
            job.MarkAsHeldOnMaster();
        }

        var notSavedCount = 0;
        foreach (var partition in pendingJobs.Partition(MasterMaxBatchSize))
        {
            var partitionList = partition.ToList();
            try
            {
                var updated = await backgroundAgentWorker.WorkerClusterOperations
                    .ExecWithRetryAsync(o => o.BulkUpdateAsync(partitionList));
                notSavedCount += partitionList.Count - updated.Count;
            }
            catch (Exception ex)
            {
                logger.Error($"Couldn't move {partitionList.Count} job(s) to master during the Completing drain; the deadline runner recovers them.",
                    JobMasterLogCategory.Bucket, bucketId, ex);
            }
        }

        if (notSavedCount > 0)
        {
            logger.Warn($"{notSavedCount} job(s) not moved to master during the Completing drain: they changed on master " +
                        "(probably taken by a recovery runner after the bucket was lost).",
                JobMasterLogCategory.Bucket, bucketId);
        }
    }

    /// <summary>
    /// Resolves and invokes the handler for a single job, managing the full execution
    /// state machine: cluster-active guard → recurring-schedule overlap lock → handler
    /// invocation → success/timeout/conflict/error paths. The priority-based inter-job
    /// delay is applied in the <c>finally</c> block regardless of outcome.
    /// </summary>
    // taskItemStopControl: the job's stop control (a child of the runner's); only its abort cancels the job. The job's
    // timeout is the handler's own (handlerTimeout below), so the work around the handler doesn't eat into it.
    private async Task ExecuteJobAsync(JobRecord jobRawModel, IServiceScope scope, StopControl taskItemStopControl)
    {
        var stopwatch = Stopwatch.StartNew();

        string? lockRecurringScheduleProcessingToken = null;
        var lockRecurringScheduleProcessingKey = jobRawModel.SourceId.HasValue && jobRawModel.TriggerSourceType.IsRecurringTrigger()
            ? lockKeys.RecurringScheduleProcessingLock(jobRawModel.SourceId.Value)
            : null;
        try
        {
            if (string.IsNullOrEmpty(this.bucketId))
            {
                return;
            }

            // Its abort was confirmed while it waited in the task queue: ends here, without running.
            if (aborter.IsAbortingOnTaskQueueControl(jobRawModel.Id))
            {
                await aborter.AbortNotStartedAsync(jobRawModel);
                return;
            }

            // The worker is stopping, gracefully or not: don't start it (it may not finish, and the app's services may
            // already be gone). Only the jobs already running finish.
            if (backgroundAgentWorker.StopImmediatelyRequested || backgroundAgentWorker.GracefulStopRequested)
            {
                jobRawModel.MarkAsHeldOnMaster();
                await this.UpdateSingleJobAsync(jobRawModel);
                return;
            }

            var config = this.masterClusterConfigurationService.Get();
            if (config == null || config.ClusterMode != ClusterConfigurationRecordMode.Active)
            {
                jobRawModel.MarkAsHeldOnMaster();
                await this.UpdateSingleJobAsync(jobRawModel);
                return;
            }

            var bucket = masterBucketsService.Get(this.bucketId!);
            if (bucket is null || (bucket.Status != BucketRecordStatus.Active && bucket.Status != BucketRecordStatus.Completing))
            {
                jobRawModel.MarkAsHeldOnMaster();
                await this.UpdateSingleJobAsync(jobRawModel);
                return;
            }
            
            JobExecutionRecord? execution = null;
            // Where it failed decides whose failure it is: before the handler ran, or after it succeeded, it isn't the job's.
            var handlerStarted = false;
            var handlerSucceeded = false;
            HandlerStopControl? handlerTimeout = null;
            var handlerStopwatch = new Stopwatch();
            try
            {
                RecurringScheduleContext? recurringScheduleContext = null;
                
                if (jobRawModel.SourceId.HasValue && jobRawModel.TriggerSourceType.IsRecurringTrigger())
                {
                    lockRecurringScheduleProcessingToken = distributedLockerService.TryLock(
                        lockRecurringScheduleProcessingKey!,
                        jobRawModel.Timeout.Add(TimeSpan.FromMinutes(1)));

                    if (lockRecurringScheduleProcessingToken == null)
                    {
                        logger.Warn($"Recurring schedule {jobRawModel.SourceId.Value.ToBase64()} has an overlapping job still executing.", JobMasterLogCategory.RecurringSchedule, jobRawModel.SourceId.Value);

                        // Read only on this rare path, to show which schedule's expression overlapped.
                        var overlappingSchedule = await masterRecurringSchedulesService.GetAsync(jobRawModel.SourceId.Value);
                        var overlapMessage = JobExecutionMessages.RecurringOverlap(
                            jobRawModel.SourceId.Value, overlappingSchedule?.ExpressionTypeId, overlappingSchedule?.Expression);
                        logger.Error(ForLog(jobRawModel, overlapMessage), JobMasterLogCategory.JobExecution, jobRawModel.Id);

                        execution = jobRawModel.ProcessingStarted();

                        jobRawModel.MarkAsFailed();
                        execution.Fail(overlapMessage);
                        await this.UpdateSingleJobAsync(jobRawModel, execution);
                        
                        return;
                    }

                    // Check recurring schedule again at execution time (job may have been onboarded before cancellation)
                    var (validationResult, recurringSchedule) = await ValidateRecurringScheduleAsync(
                        jobRawModel.SourceId.Value,
                        jobRawModel.GetSafeNextPlanExecutionAt(),
                        jobRawModel.Id);

                    switch (validationResult)
                    {
                        case RecurringScheduleValidationResult.NotFound:
                            var notFoundMessage = JobExecutionMessages.RecurringScheduleNotFound(jobRawModel.SourceId.Value);
                            logger.Error(ForLog(jobRawModel, notFoundMessage), JobMasterLogCategory.JobExecution, jobRawModel.Id);
                            jobRawModel.MarkAsFailed();
                            execution = jobRawModel.ProcessingStarted();
                            execution.Fail(notFoundMessage);
                            await this.UpdateSingleJobAsync(jobRawModel, execution);
                            return;

                        case RecurringScheduleValidationResult.Terminated:
                            jobRawModel.TryToCancel(ignoreOnBoarding: true);
                            await this.UpdateSingleJobAsync(jobRawModel);
                            return;

                        case RecurringScheduleValidationResult.StaticIdle:
                            backgroundAgentWorker.WorkerClusterOperations.MarkAsHeldOnMaster(jobRawModel.Id);
                            return;
                    }

                    recurringScheduleContext = RecurringScheduleMapper.ToContext(recurringSchedule!);
                }

                taskItemStopControl.AbortToken.ThrowIfCancellationRequested();

                execution = jobRawModel.ProcessingStarted();
                await this.UpdateSingleJobAsync(jobRawModel);

                var job = jobRawModel.ToJob();
                var jobContext = JobMapper.ToJobContext(job);
                jobContext.RecurringSchedule = recurringScheduleContext;

                var jobHandler = scope.ServiceProvider.GetJobHandler(job.JobDefinitionId);
                taskItemStopControl.AbortToken.ThrowIfCancellationRequested();

                // The job's Timeout covers exactly the handler: the clock starts here. The handler only stops at it if it
                // observes this token.
                handlerTimeout = StopControlFactory.ForHandler(taskItemStopControl, jobRawModel.Timeout);
                jobContext.CancellationToken = handlerTimeout.Token;

                handlerStarted = true;
                handlerStopwatch.Start();
                await jobHandler.HandleAsync(jobContext);
                handlerStopwatch.Stop();
                handlerSucceeded = true;

                jobRawModel.MarkAsSucceeded();
                execution.Succeed();
                await this.UpdateSingleJobAsync(jobRawModel, execution);

                stopwatch.Stop();
                // Definition id and duration only: never the job's message data or metadata.
                logger.Info(ForLog(jobRawModel, JobExecutionMessages.Succeeded(handlerStopwatch.ElapsedMilliseconds)),
                    JobMasterLogCategory.JobExecution, jobRawModel.Id);
            }
            catch (Exception ce) when (exceptionClassifier.Classify(ce) == StorageErrorKind.VersionConflict)
            {
                var existingJob = await this.masterJobsService.GetAsync(jobRawModel.Id);
                if (existingJob!.Status.IsFinalStatus())
                {
                    logger.Warn($"Job execution conflict: job is already in a final status ({existingJob.Status}). Likely executed by another process.", JobMasterLogCategory.JobExecution, jobRawModel.Id);
                    return;
                }

                if (existingJob.Status == JobRecordStatus.OnMaster)
                {
                    logger.Warn("Job execution conflict. Job is held on master", JobMasterLogCategory.JobExecution, jobRawModel.Id);
                    return;
                }

                var conflictMessage = JobExecutionMessages.ConcurrentChange(existingJob.Status.ToPublic());
                logger.Error(ForLog(jobRawModel, conflictMessage), JobMasterLogCategory.JobExecution, jobRawModel.Id, exception: ce);

                if (execution != null)
                {
                    execution.Fail(conflictMessage);
                    await backgroundAgentWorker.WorkerClusterOperations
                        .ExecWithRetryAsync(o => o.AddJobExecutionAsync(execution), millisecondsToDelay: 50);
                }
            }
            catch (Exception) when (!handlerSucceeded && aborter.IsAbortingOnTaskQueueControl(jobRawModel.Id))
            {
                // Asked to abort, before or during the handler: its token was cancelled, or it threw anyway. Ends here,
                // not retried, and no failure counted. Checked before the stop and retry paths below.
                handlerStopwatch.Stop();
                var abortedMessage = JobExecutionMessages.Aborted(handlerStarted ? handlerStopwatch.ElapsedMilliseconds : null);
                jobRawModel.MarkAsAborted();
                execution?.Fail(abortedMessage);
                logger.Info(ForLog(jobRawModel, abortedMessage), JobMasterLogCategory.JobExecution, jobRawModel.Id);
                await this.UpdateSingleJobAsync(jobRawModel, execution);
            }
            catch (ObjectDisposedException) when (!handlerStarted)
            {
                // The app's container is gone before the handler ran (the app is stopping): not the job's failure.
                logger.Warn(ForLog(jobRawModel, "Not started: the app is stopping. Back on master."),
                    JobMasterLogCategory.JobExecution, jobRawModel.Id);
                jobRawModel.MarkAsHeldOnMaster();
                await this.UpdateSingleJobAsync(jobRawModel);
            }
            catch (OperationCanceledException) when (!handlerSucceeded && (taskItemStopControl.IsAborted() || handlerTimeout?.IsImmediateGracefulStopOver() == true))
            {
                // The worker is stopping, before or during the handler: interrupted, not the job's failure.
                logger.Warn(ForLog(jobRawModel, "Interrupted: the worker is stopping. Back on master."),
                    JobMasterLogCategory.JobExecution, jobRawModel.Id);
                jobRawModel.MarkAsHeldOnMaster();
                await this.UpdateSingleJobAsync(jobRawModel);
            }
            catch (OperationCanceledException) when (!handlerSucceeded && handlerTimeout?.IsCancellationRequested == true)
            {
                // A real timeout: the handler had exactly its Timeout.
                handlerStopwatch.Stop();
                var timeoutException = new TimeoutException(
                    $"Timed out after {handlerStopwatch.ElapsedMilliseconds} ms (timeout {jobRawModel.Timeout:c}).");
                var nextStep = await RetryOrFailAsync(jobRawModel, timeoutException, taskItemStopControl);
                var message = JobExecutionMessages.TimedOut(handlerStopwatch.ElapsedMilliseconds, jobRawModel.Timeout, nextStep);

                execution?.Fail(message);

                logger.Error(ForLog(jobRawModel, message), JobMasterLogCategory.JobExecution, jobRawModel.Id);

                await this.UpdateSingleJobAsync(jobRawModel, execution);
            }
            catch (Exception e) when (handlerSucceeded)
            {
                // The handler did its work; only saving that failed. Not the job's failure: no retry counted. If the
                // save never reached master the job stays Processing, and the deadline runner runs it again.
                stopwatch.Stop();
                logger.Error(ForLog(jobRawModel, "Succeeded, but saving the result failed; it may run again."),
                    JobMasterLogCategory.JobExecution, jobRawModel.Id, exception: e);
            }
            catch (Exception e)
            {
                // The handler's own run time when it ran; otherwise the time until the failure (e.g. resolving it).
                stopwatch.Stop();
                handlerStopwatch.Stop();
                await HandleErrorAsync(jobRawModel, execution, handlerStarted ? handlerStopwatch : stopwatch, e, taskItemStopControl);
            }
            finally
            {
                handlerTimeout?.Dispose();
                var delay = GetPriorityDelay(priority);
                await RunnerDelayUtil.DelayAsync(delay, backgroundAgentWorker.StopControl.StopToken);
            }
        }
        finally
        {
            aborter.Forget(jobRawModel.Id);

            if (lockRecurringScheduleProcessingKey != null)
            {
                distributedLockerService.ReleaseLock(lockRecurringScheduleProcessingKey, lockRecurringScheduleProcessingToken);
            }
        }
    }
    
    private bool IsIdle()
    {
        lock (jobsToFlushLock)
        {
            return jobsToFlush.Count == 0
                   && OnBoardingControl.CountItems() == 0
                   && TaskQueueControl.CountRunning() == 0
                   && TaskQueueControl.CountWaiting() == 0;
        }
    }

    private bool IsFlushPending(Guid jobId)
    {
        lock (jobsToFlushLock)
        {
            return jobsToFlush.Any(j => j.Id == jobId);
        }
    }

    // Jobs that left jobsToFlush without a flush (aborted): their flush retry count no longer applies.
    private void RemoveFlushPending(ICollection<Guid> jobIds)
    {
        lock (jobsToFlushLock)
        {
            jobsToFlush.RemoveAll(j => jobIds.Contains(j.Id));
        }

        foreach (var jobId in jobIds)
        {
            flushRequeueAttemptCounts.Remove(jobId);
        }
    }

    /// <summary>
    /// Computes the postpone duration for deadline-exceeded jobs that are safe to defer.
    /// In error mode (a recent <see cref="PulseAsync"/> failure within <see cref="ErrorHoldDuration"/>)
    /// returns <see cref="MinPostponeDuration"/> to retry quickly without overwhelming a struggling engine.
    /// In normal mode the average running job timeout * PostponeFactor is added as a buffer so the job is not recalled
    /// before the current cohort is likely to have finished.
    /// Falls back to <see cref="MinPostponeDuration"/> when nothing is currently running.
    /// </summary>
    private TimeSpan ComputePostponeTimeSpan()
    {
        if (lastErrorAtUtc != DateTime.MinValue && DateTime.UtcNow < lastErrorAtUtc + ErrorHoldDuration)
        {
            return MinPostponeDuration;
        }

        var runningTimeouts = TaskQueueControl.GetRunningTimeouts().ToList();
        if (runningTimeouts.Count == 0)
        {
            return MinPostponeDuration;
        }

        var avgTicks = (long)runningTimeouts.Average(t => t.Ticks) * PostponeFactor;
        return TimeSpan.FromTicks(avgTicks) + JobMasterConstants.JobProcessDeadlineDefaultDuration;
    }

    /// <summary>
    /// Returns how long a slot stays held after each job, for the given priority level.
    /// Higher-priority buckets use shorter delays to achieve greater throughput.
    /// </summary>
    private static TimeSpan GetPriorityDelay(JobPriority priority) => priority switch
    {
        JobPriority.VeryLow => TimeSpan.FromMilliseconds(100),
        JobPriority.Low => TimeSpan.FromMilliseconds(50),
        JobPriority.Medium => TimeSpan.FromMilliseconds(25),
        JobPriority.High => TimeSpan.FromMilliseconds(10),
        JobPriority.Critical => TimeSpan.FromMilliseconds(5),
        _ => TimeSpan.FromMilliseconds(250)
    };

    /// <summary>
    /// Retries the failed job, with the delay from the cluster's retry settings, or fails it for good.
    /// Returns what happened, appended to the failed execution's message: the delay and where it came from, or why
    /// it failed for good. Recorded per attempt, so it's what this worker actually applied.
    /// </summary>
    private async Task<string> RetryOrFailAsync(JobRecord job, Exception exception, StopControl taskItemStopControl)
    {
        var settings = backgroundAgentWorker.ClusterConnConfig.CastToEngineConfig().RetrySettings;
        if (!job.HasRetriesLeft())
        {
            job.MarkAsFailed();
            return settings.MaxRetriesReachedLog(job.MaxNumberOfRetries);
        }

        var outcome = await retryDecider.DecideAsync(job, exception, taskItemStopControl);
        if (outcome.IsStopEarly)
        {
            job.MarkAsFailed();
            return settings.StoppedEarlyLog(outcome.Reason);
        }

        job.ScheduleRetry(outcome.Delay);
        return settings.RetryingLog(outcome.Delay, outcome.Resolution);
    }

    /// <summary>
    /// Handles an unexpected exception from job execution: logs the failure, increments
    /// the retry counter (or marks the job as permanently failed if retries are exhausted),
    /// records the failed execution, and persists the updated state.
    /// </summary>
    private async Task HandleErrorAsync(JobRecord job, JobExecutionRecord? execution, Stopwatch stopwatch, Exception e, StopControl taskItemStopControl)
    {
        var nextStep = await RetryOrFailAsync(job, e, taskItemStopControl);
        var message = JobExecutionMessages.HandlerFailed(stopwatch.ElapsedMilliseconds, e, nextStep);

        execution?.Fail(message);

        logger.Error(ForLog(job, message), JobMasterLogCategory.JobExecution, job.Id, exception: e);

        await this.UpdateSingleJobAsync(job, execution);
    }

    // The log list shows many jobs, so its line names the handler; the execution is already shown under its job.
    internal static string ForLog(JobRecord job, string message)
    {
        return $"Job {job.JobDefinitionId}: {message}";
    }

    private enum RecurringScheduleValidationResult
    {
        Valid,
        NotFound,
        Terminated,
        StaticIdle
    }

    /// <summary>
    /// Validates that a recurring schedule is still eligible to run a job at
    /// <paramref name="jobScheduledAt"/>. Returns one of four outcomes:
    /// <see cref="RecurringScheduleValidationResult.Valid"/> if execution should proceed,
    /// <see cref="RecurringScheduleValidationResult.NotFound"/> if the schedule no longer exists,
    /// <see cref="RecurringScheduleValidationResult.Terminated"/> if it ended before the job's
    /// scheduled time, or <see cref="RecurringScheduleValidationResult.StaticIdle"/> if the
    /// static definition's keep-alive has lapsed.
    /// </summary>
    private async Task<(RecurringScheduleValidationResult result, RecurringScheduleRecord? schedule)> ValidateRecurringScheduleAsync(
        Guid recurringScheduleId,
        DateTime jobScheduledAt,
        Guid jobId)
    {
        // For old jobs (>5 min in past), use UtcNow to prevent them from being valid indefinitely
        // For recent/future jobs, use their actual ScheduledAt time
        var dateToCheck = jobScheduledAt.AddMinutes(5) > DateTime.UtcNow ? jobScheduledAt : DateTime.UtcNow;
        var recurringSchedule = await masterRecurringSchedulesService.GetAsync(recurringScheduleId);

        if (recurringSchedule is null)
        {
            logger.Error($"Recurring schedule {recurringScheduleId.ToBase64()} not found", JobMasterLogCategory.RecurringSchedule, recurringScheduleId);
            logger.Warn($"Recurring schedule {recurringScheduleId.ToBase64()} not found", JobMasterLogCategory.JobExecution, jobId);
            return (RecurringScheduleValidationResult.NotFound, null);
        }

        if (recurringSchedule.Status.IsFinalStatus())
        {
            if (!recurringSchedule.TerminatedAt.HasValue)
            {
                recurringSchedule.TerminatedAt = DateTime.UtcNow;
                logger.Error($"Recurring schedule {recurringScheduleId.ToBase64()} is in a final status but has no TerminatedAt set. Using UtcNow as fallback.", JobMasterLogCategory.RecurringSchedule, recurringScheduleId);
            }

            if (recurringSchedule.TerminatedAt.HasValue && recurringSchedule.TerminatedAt.Value > dateToCheck)
            {
                return (RecurringScheduleValidationResult.Valid, recurringSchedule);
            }

            logger.Warn($"Recurring schedule {recurringScheduleId.ToBase64()} was terminated (cancelled, inactive, or completed).", JobMasterLogCategory.RecurringSchedule, recurringScheduleId);
            logger.Warn($"Job {jobId.ToBase64()} cancelled because recurring schedule {recurringScheduleId.ToBase64()} was terminated (cancelled, inactive, or completed).", JobMasterLogCategory.JobExecution, jobId);
            return (RecurringScheduleValidationResult.Terminated, recurringSchedule);
        }

        if (recurringSchedule.IsStaticIdle(JobMasterRuntimeSingleton.Instance?.StartingAt))
        {
            logger.Warn($"Recurring schedule {recurringScheduleId.ToBase64()} is static idle.", JobMasterLogCategory.RecurringSchedule, recurringScheduleId);
            logger.Warn($"Job {jobId.ToBase64()} held on master because recurring schedule {recurringScheduleId.ToBase64()} is static idle.", JobMasterLogCategory.JobExecution, jobId);
            return (RecurringScheduleValidationResult.StaticIdle, recurringSchedule);
        }

        return (RecurringScheduleValidationResult.Valid, recurringSchedule);
    }

    private async Task UpdateSingleJobAsync(JobRecord jobRawModel, JobExecutionRecord? execution = null)
    {
        await this.backgroundAgentWorker.WorkerClusterOperations
            .ExecWithRetryAsync(async o => await o.UpdateAsync(jobRawModel, execution, singleJobUpdateThrottler), millisecondsToDelay: 50);
        aborter.AfterSave(jobRawModel);
    }

    private void UpdateSingleJob(JobRecord jobRawModel)
    {
        this.backgroundAgentWorker.WorkerClusterOperations.Update(jobRawModel, throttler: singleJobUpdateThrottler);
        aborter.AfterSave(jobRawModel);
    }

    private class RecentlyHeldOnMaster
    {
        public Guid JobId { get; set; }
        public string? Version { get; set; }
        
        public DateTime ExpiresAt { get; set; }
    }
}
