using System.Collections.Concurrent;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;

namespace JobMaster.Engine.Background.Runners.JobsExecution;

/// <summary>
/// The abort of a bucket's jobs, for its <see cref="JobsExecutionEngine"/>. <see cref="AbortSignalsAsync"/>, run by
/// each pulse at most once a second, reads the <see cref="SignalType.JobAbort"/> signals from memory and sorts out
/// those whose job is in the task queue, in onboarding or pending a flush (the engine's <c>jobsToFlush</c>). Those jobs
/// are read from master, and a signal applies only when its run matches the stored job
/// (<see cref="JobAbortSignals.IsForRun"/>).
/// <para>
/// A job in the task queue gets its token cancelled: a running handler gets the cancellation, and any exception after it
/// ends the job <see cref="JobRecordStatus.Aborted"/>, not retried (a handler that finishes anyway ends
/// <c>Succeeded</c>); a waiting one is saved <c>Aborted</c> when its run starts, without running. Jobs in onboarding or
/// pending a flush are saved <c>Aborted</c> from their stored copies in one bulk save; a flush-pending one is then
/// taken out of <c>jobsToFlush</c>, and in onboarding the version check in <c>PreEnqueue</c> drops the copy still held
/// there.
/// </para>
/// <para>
/// A signal is acked once its job's final status is saved (<see cref="AfterSave"/>), or when the stored job is already
/// final, gone, or on another run. <see cref="AbortSignalsAsync"/> and <see cref="AckAsync"/> run under the engine lock;
/// <see cref="IsAbortingOnTaskQueueControl"/>, <see cref="AfterSave"/>, <see cref="AbortNotStartedAsync(JobRecord)"/> and
/// <see cref="Forget"/> are also called by the jobs' own tasks.
/// </para>
/// </summary>
internal sealed class JobExecutionAborter
{
    private static readonly TimeSpan CheckInterval = TimeSpan.FromSeconds(1);

    private readonly IJobMasterLogger logger;
    private readonly IMasterSignalService signalService;
    private readonly IMasterJobsService masterJobsService;
    private readonly IWorkerClusterOperations clusterOperations;
    private readonly string clusterId;
    private readonly string bucketId;
    private readonly ITaskQueueControl<JobRecord> taskQueueControl;
    private readonly IOnBoardingControl<JobRecord> onBoardingControl;
    
    private readonly Func<Guid, bool> isFlushPending;
    private readonly Action<ICollection<Guid>> removeFlushPending;

    private DateTime nextCheckAtUtc = DateTime.MinValue;

    // Jobs whose abort was confirmed against master and whose token was cancelled, until their run ends. Read by the
    // jobs' own tasks, outside the engine lock.
    private readonly ConcurrentDictionary<Guid, byte> abortingJobIdsOnTaskQueueControl = new();

    // Signals done with (the job's final status is saved, or the signal doesn't apply): acked on the next check.
    private readonly ConcurrentQueue<Guid> signalsToAck = new();

    // Signals already handled here, skipped until they're gone from the copy in memory (it's up to a few seconds
    // old), so the same job isn't read from master again. Only used under the engine lock.
    private readonly HashSet<Guid> handledSignalJobIds = new();

    // Where an abort signal's job is in the engine.
    private enum AbortSignalJobState
    {
        TaskQueue,
        OnBoarding,
        FlushPending,
    }

    public JobExecutionAborter(
        IJobMasterLogger logger,
        IMasterSignalService signalService,
        IMasterJobsService masterJobsService,
        IWorkerClusterOperations clusterOperations,
        string clusterId,
        string bucketId,
        ITaskQueueControl<JobRecord> taskQueueControl,
        IOnBoardingControl<JobRecord> onBoardingControl,
        Func<Guid, bool> isFlushPending,
        Action<ICollection<Guid>> removeFlushPending)
    {
        this.logger = logger;
        this.signalService = signalService;
        this.masterJobsService = masterJobsService;
        this.clusterOperations = clusterOperations;
        this.clusterId = clusterId;
        this.bucketId = bucketId;
        this.taskQueueControl = taskQueueControl;
        this.onBoardingControl = onBoardingControl;
        this.isFlushPending = isFlushPending;
        this.removeFlushPending = removeFlushPending;
    }

    private int GetMasterMaxBatchSize()
    {
        return OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(clusterId);
    }

    /// <summary>Whether the job's abort was confirmed: its run ends <c>Aborted</c>.</summary>
    public bool IsAbortingOnTaskQueueControl(Guid jobId)
    {
        return abortingJobIdsOnTaskQueueControl.ContainsKey(jobId);
    }

    /// <summary>The job's run is over (whatever its outcome): nothing left to abort.</summary>
    public void Forget(Guid jobId)
    {
        abortingJobIdsOnTaskQueueControl.TryRemove(jobId, out _);
    }

    /// <summary>A final status is saved: a confirmed abort is done, whichever status the job ended in.</summary>
    public void AfterSave(JobRecord job)
    {
        if (job.Status.IsFinalStatus() && abortingJobIdsOnTaskQueueControl.TryRemove(job.Id, out _))
        {
            signalsToAck.Enqueue(job.Id);
        }
    }

    /// <summary>
    /// A job whose abort was confirmed while it waited in the task queue: saved <c>Aborted</c> without running.
    /// </summary>
    public async Task AbortNotStartedAsync(JobRecord job)
    {
        var aborted = await AbortNotStartedAsync(new[] { job });
        foreach (var abortedJob in aborted)
        {
            AfterSave(abortedJob);
        }
    }

    /// <summary>
    /// At most once every <see cref="CheckInterval"/>: acks the signals done with since the last check (the jobs' final
    /// saves), checks the abort signals, then acks the ones that check finished with.
    /// </summary>
    public async Task AbortSignalsAsync()
    {
        var nowUtc = DateTime.UtcNow;
        if (nowUtc < nextCheckAtUtc)
        {
            return;
        }

        nextCheckAtUtc = nowUtc + CheckInterval;

        await AckAsync();
        try
        {
            await CheckSignalsAsync();
        }
        finally
        {
            await AckAsync();
        }
    }

    /// <summary>
    /// Reads the abort signals from memory, sorts out those whose job is in the engine, reads those jobs from master and
    /// aborts the ones whose run matches. A failed read is tried again on the next check.
    /// </summary>
    private async Task CheckSignalsAsync()
    {
        IList<SignalRecord> signals;
        try
        {
            signals = await signalService.GetAsync(SignalType.JobAbort);
        }
        catch (Exception e)
        {
            logger.Warn($"Couldn't read the abort signals for bucket {bucketId}; checked again on the next pulse: {e.Message}",
                JobMasterLogCategory.Bucket, bucketId, e);
            return;
        }

        var signalsDataList = signals
            .Select(x => JobAbortSignals.TryRead(x))
            .Where(x => x != null)
            .Select(x => x!)
            .ToList();
        
        if (signalsDataList.Count < signals.Count)
        {
            logger.Warn($"Ignored {signals.Count - signalsDataList.Count} abort signal(s) that can't be read.",
                JobMasterLogCategory.Bucket, bucketId);
        }

        // Gone from memory (acked, or expired): nothing left to skip.
        handledSignalJobIds.RemoveWhere(id => !signalsDataList.Any(x => x.JobId == id));

        // 1. Triage: only the signals whose job is in the engine, at most one master batch per check, so the read and
        // the save below never need partitions. The rest wait for the next check.
        var maxBatchSize = GetMasterMaxBatchSize();
        var signalsToAbortCount = 0;
        var signalsToAbort = new Dictionary<AbortSignalJobState, List<JobAbortSignalData>>();
        foreach (var data in signalsDataList)
        {
            if (handledSignalJobIds.Contains(data.JobId) ||
                abortingJobIdsOnTaskQueueControl.ContainsKey(data.JobId))
            {
                continue;
            }

            if (signalsToAbortCount >= maxBatchSize)
            {
                break;
            }

            AbortSignalJobState state;
            if (taskQueueControl.Contains(data.JobId.ToString()))
            {
                state = AbortSignalJobState.TaskQueue;
            }
            else if (onBoardingControl.Contains(data.JobId.ToString()))
            {
                state = AbortSignalJobState.OnBoarding;
            }
            else if (isFlushPending(data.JobId))
            {
                state = AbortSignalJobState.FlushPending;
            }
            else
            {
                continue;
            }

            if (!signalsToAbort.TryGetValue(state, out var list))
            {
                signalsToAbort[state] = list = new List<JobAbortSignalData>();
            }

            list.Add(data);
            signalsToAbortCount++;
        }

        // Left the task queue without running (e.g. dropped while stopping): nothing more to abort here.
        foreach (var jobId in abortingJobIdsOnTaskQueueControl.Keys)
        {
            if (!taskQueueControl.Contains(jobId.ToString()))
            {
                abortingJobIdsOnTaskQueueControl.TryRemove(jobId, out _);
            }
        }

        if (signalsToAbort.Count == 0)
        {
            return;
        }

        // 2. The jobs from master: the copies held in the engine can be older.
        var jobIds = signalsToAbort.Values.SelectMany(x => x).Select(x => x.JobId).ToList();
        IDictionary<Guid, JobRecord> storedJobs;
        try
        {
            var jobRecords = await masterJobsService.QueryAsync(
                new JobQueryCriteria
                {
                    JobIds = jobIds,
                    CountLimit = jobIds.Count
                });

            storedJobs = jobRecords.ToDictionary(x => x.Id);
        }
        catch (Exception e)
        {
            logger.Warn($"Couldn't read {jobIds.Count} job(s) to abort for bucket {bucketId}; checked again on the next pulse: {e.Message}",
                JobMasterLogCategory.Bucket, bucketId, e);
            return;
        }

        // 3. Abort the ones that still apply, place by place.
        // Task queue. Running: its handler gets the cancellation. Waiting: saved Aborted when its run starts.
        var taskQueueJobsToAbort =
            GetStillToAbort(AbortSignalJobState.TaskQueue, signalsToAbort, storedJobs);
        foreach (var job in taskQueueJobsToAbort)
        {
            abortingJobIdsOnTaskQueueControl.TryAdd(job.Id, 0);
            if (taskQueueControl.TryAbort(job.Id.ToString()))
            {
                logger.Info("Abort requested: the job's cancellation token is cancelled.", JobMasterLogCategory.JobExecution, job.Id);
            }
            else
            {
                // Left the task queue in between: triaged again on the next check.
                abortingJobIdsOnTaskQueueControl.TryRemove(job.Id, out _);
            }
        }

        // Onboarding: saved from the stored copy; the one held there then fails its version check in PreEnqueue, and
        // is dropped.
        var onBoardingJobsToAbort =
            GetStillToAbort(AbortSignalJobState.OnBoarding, signalsToAbort, storedJobs);
        var onBoardingJobsAborted = await AbortNotStartedAsync(onBoardingJobsToAbort);
        foreach (var job in onBoardingJobsAborted)
        {
            DoneWithSignal(job.Id);
        }

        // Flush pending: saved from the stored copy, then taken out of the engine's jobsToFlush.
        var flushPendingJobsToAbort =
            GetStillToAbort(AbortSignalJobState.FlushPending, signalsToAbort, storedJobs);
        var flushPendingJobsAborted = await AbortNotStartedAsync(flushPendingJobsToAbort);
        if (flushPendingJobsAborted.Count > 0)
        {
            var abortedIds = new HashSet<Guid>(flushPendingJobsAborted.Select(x => x.Id));
            removeFlushPending(abortedIds);
            foreach (var jobId in abortedIds)
            {
                DoneWithSignal(jobId);
            }
        }
    }

    /// <summary>
    /// Acks the signals done with, at most <see cref="GetMasterMaxBatchSize"/> per call: the rest wait for the next call.
    /// A failed ack is tried again on the next call.
    /// </summary>
    public async Task AckAsync()
    {
        var jobIds = new List<Guid>();
        while (jobIds.Count < GetMasterMaxBatchSize() && signalsToAck.TryDequeue(out var jobId))
        {
            jobIds.Add(jobId);
        }

        if (jobIds.Count == 0)
        {
            return;
        }

        try
        {
            var resourceIds = jobIds.Distinct().Select(JobAbortSignals.ResourceId).ToList();
            await signalService.AckAsync(SignalType.JobAbort, resourceIds);
        }
        catch (Exception e)
        {
            foreach (var jobId in jobIds)
            {
                signalsToAck.Enqueue(jobId);
            }

            logger.Warn($"Couldn't ack {jobIds.Count} abort signal(s) for bucket {bucketId}; tried again on the next check: {e.Message}",
                JobMasterLogCategory.Bucket, bucketId, e);
        }
    }

    // The stored jobs of one place whose signal still applies. The other signals are done with: their job is gone,
    // already ended, or on another run (rescheduled since).
    private List<JobRecord> GetStillToAbort(
        AbortSignalJobState state,
        IDictionary<AbortSignalJobState, List<JobAbortSignalData>> signalsToAbort,
        IDictionary<Guid, JobRecord> storedJobs)
    {
        var result = new List<JobRecord>();
        if (!signalsToAbort.TryGetValue(state, out var signals))
        {
            return result;
        }

        foreach (var data in signals)
        {
            if (storedJobs.TryGetValue(data.JobId, out var storedJob) &&
                !storedJob.Status.IsFinalStatus() &&
                JobAbortSignals.IsForRun(data.ScheduledAt, storedJob))
            {
                result.Add(storedJob);
                continue;
            }

            DoneWithSignal(data.JobId);
        }

        return result;
    }

    private void DoneWithSignal(Guid jobId)
    {
        handledSignalJobIds.Add(jobId);
        signalsToAck.Enqueue(jobId);
    }

    // Saved as Aborted without running, no execution recorded, in one bulk save (the triage keeps it within one master
    // batch). Returns the jobs saved. A job not saved keeps its signal: the next check reads it again (onboarding, flush
    // pending), or the deadline check sends it back to master and the next bucket aborts it (task queue).
    private async Task<IList<JobRecord>> AbortNotStartedAsync(IList<JobRecord> jobs)
    {
        var saved = new List<JobRecord>();
        if (jobs.Count == 0)
        {
            return saved;
        }

        foreach (var job in jobs)
        {
            job.MarkAsAborted();
        }

        IList<JobRecord> updated;
        try
        {
            updated = await clusterOperations.ExecWithRetryAsync(o => o.BulkUpdateAsync(jobs), millisecondsToDelay: 50);
        }
        catch (Exception e)
        {
            foreach (var job in jobs)
            {
                logger.Error("Abort not saved.", JobMasterLogCategory.JobExecution, job.Id, exception: e);
            }

            return saved;
        }

        var updatedIds = new HashSet<Guid>(updated.Select(x => x.Id));
        foreach (var job in jobs)
        {
            if (updatedIds.Contains(job.Id))
            {
                saved.Add(job);
                logger.Info(JobsExecutionEngine.ForLog(job, JobExecutionMessages.Aborted(null)), JobMasterLogCategory.JobExecution, job.Id);
            }
            else
            {
                logger.Warn("Abort not saved: the job changed on master (probably held on master or taken by another bucket).",
                    JobMasterLogCategory.JobExecution, job.Id);
            }
        }

        return saved;
    }
}
