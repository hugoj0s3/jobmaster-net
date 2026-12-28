using JobMaster.Sdk;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;

namespace JobMaster.Engine.Background.Runners.CleanUpData;

/// <summary>
/// Deletes signals that are done with but were never acked, so they don't wait for their 24 h time to live. Only
/// signals at least <see cref="JobMasterConstants.SignalsCleanupMinAge"/> old are checked, so the one that should react
/// has had time to see them:
/// <list type="bullet">
/// <item>Job abort: the job is gone, has ended, or was rescheduled since (another run).</item>
/// <item>Graceful stop: the worker is gone, isn't alive, or is already stopping (saved on its record).</item>
/// <item>Immediate stop: the worker is gone or isn't alive. An alive one acks its own at the end of its stop.</item>
/// </list>
/// Each delete is logged with its reason (<see cref="IMasterSignalService.DeleteAsync"/>). A distributed lock keeps
/// it to one coordinator at a time.
/// </summary>
internal sealed class CleanupSignalsRunner : JobMasterRunner, ICleanupSignalsRunner
{
    private readonly IMasterSignalService signalService;
    private readonly IMasterJobsService masterJobsService;
    private readonly IMasterAgentWorkersService masterAgentWorkersService;
    private readonly IMasterDistributedLockerService masterDistributedLockerService;
    private readonly JobMasterLockKeys lockKeys;

    public CleanupSignalsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        signalService = backgroundAgentWorker.GetClusterAwareService<IMasterSignalService>();
        masterJobsService = backgroundAgentWorker.GetClusterAwareService<IMasterJobsService>();
        masterAgentWorkersService = backgroundAgentWorker.GetClusterAwareService<IMasterAgentWorkersService>();
        masterDistributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        lockKeys = JobMasterLockKeys.For(backgroundAgentWorker.ClusterConnConfig.ClusterId);
    }

    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromMinutes(1);

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (BackgroundAgentWorker.GracefulStopRequested)
        {
            return OnTickResult.Skipped(this);
        }

        var lockToken = masterDistributedLockerService.TryLock(lockKeys.SignalsCleanupLock(), TimeSpan.FromMinutes(2));
        if (lockToken == null)
        {
            return OnTickResult.Locked(this);
        }

        try
        {
            var sentBefore = DateTime.UtcNow - JobMasterConstants.SignalsCleanupMinAge;
            await CleanupJobAbortsAsync(sentBefore, ct);
            await CleanupWorkerStopsAsync(SignalType.WorkerGracefulStop, sentBefore, ct);
            await CleanupWorkerStopsAsync(SignalType.WorkerImmediateStop, sentBefore, ct);
        }
        finally
        {
            masterDistributedLockerService.ReleaseLock(lockKeys.SignalsCleanupLock(), lockToken);
        }

        return OnTickResult.Success(this);
    }

    private async Task CleanupJobAbortsAsync(DateTime sentBefore, CancellationToken ct)
    {
        var signals = await OldSignalsAsync(SignalType.JobAbort, sentBefore);
        if (signals.Count == 0)
        {
            return;
        }

        var requests = new Dictionary<string, JobAbortSignalData>();
        foreach (var signal in signals)
        {
            var request = JobAbortSignals.TryRead(signal);
            if (request == null)
            {
                await signalService.DeleteAsync(SignalType.JobAbort, signal.ResourceId, "the signal can't be read");
                continue;
            }

            requests[signal.ResourceId] = request;
        }

        var storedJobs = await QueryJobsAsync(requests.Values);
        foreach (var request in requests)
        {
            ct.ThrowIfCancellationRequested();

            var reason = GetJobAbortDoneReason(request.Value, storedJobs);
            if (reason == null)
            {
                continue;
            }

            await signalService.DeleteAsync(SignalType.JobAbort, request.Key, reason);
        }
    }

    // null: not done with yet (the job hasn't ended, it can still be aborted).
    private static string? GetJobAbortDoneReason(JobAbortSignalData request, IDictionary<Guid, JobRecord> storedJobs)
    {
        if (!storedJobs.TryGetValue(request.JobId, out var job))
        {
            return "the job no longer exists";
        }

        if (!JobAbortSignals.IsForRun(request.ScheduledAt, job))
        {
            return "the job was rescheduled since; the abort was for another run";
        }

        if (job.Status.IsFinalStatus())
        {
            return $"the job has ended ({job.Status})";
        }

        return null;
    }

    private async Task<IDictionary<Guid, JobRecord>> QueryJobsAsync(ICollection<JobAbortSignalData> requests)
    {
        if (requests.Count == 0)
        {
            return new Dictionary<Guid, JobRecord>();
        }

        var jobIds = requests.Select(x => x.JobId).Distinct().ToList();
        var criteria = new JobQueryCriteria
        {
            JobIds = jobIds,
            CountLimit = jobIds.Count,
        };
        var jobs = await masterJobsService.QueryAsync(criteria);
        return jobs.ToDictionary(x => x.Id);
    }

    private async Task CleanupWorkerStopsAsync(SignalType type, DateTime sentBefore, CancellationToken ct)
    {
        var signals = await OldSignalsAsync(type, sentBefore);
        if (signals.Count == 0)
        {
            return;
        }

        var workers = await masterAgentWorkersService.QueryWorkersAsync(useCache: false);
        var workersById = workers.ToDictionary(x => x.Id, StringComparer.Ordinal);
        foreach (var signal in signals)
        {
            ct.ThrowIfCancellationRequested();

            var reason = GetWorkerStopDoneReason(type, signal.ResourceId, workersById);
            if (reason == null)
            {
                continue;
            }

            await signalService.DeleteAsync(type, signal.ResourceId, reason);
        }
    }

    // null: not done with yet (an alive worker that hasn't reacted, or one stopping immediately, which acks it itself).
    private static string? GetWorkerStopDoneReason(SignalType type, string workerId, IDictionary<string, AgentWorkerRecord> workersById)
    {
        if (!workersById.TryGetValue(workerId, out var worker))
        {
            return "the worker no longer exists";
        }

        if (!worker.IsAlive())
        {
            return "the worker isn't alive";
        }

        // A graceful stop already under way is saved on the worker: the signal isn't needed any more. Not for an
        // immediate stop: StoppingSince can be from a graceful stop, before the immediate one was seen.
        if (type == SignalType.WorkerGracefulStop && worker.StoppingSince.HasValue)
        {
            return "the worker is already stopping";
        }

        return null;
    }

    private async Task<IList<SignalRecord>> OldSignalsAsync(SignalType type, DateTime sentBefore)
    {
        var signals = await signalService.GetAsync(type);
        return signals.Where(x => x.SentAt <= sentBefore).ToList();
    }
}
