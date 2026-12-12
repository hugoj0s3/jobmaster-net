using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Models;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;

namespace JobMaster.Engine.Abstractions.Models.Jobs;

/// <summary>
/// The engine's state rules for a job. <see cref="JobRecord"/> is plain data from the SDK; every
/// transition (and the typed views of its string ids) lives here, so the rules stay inside the engine.
/// </summary>
internal static class JobRecordTransitions
{
    // ---- typed views of the string ids ---------------------------------------------------------

    public static AgentConnectionId? GetAgentConnectionId(this JobRecord job)
        => string.IsNullOrEmpty(job.AgentConnectionId) ? null : new AgentConnectionId(job.AgentConnectionId!);

    public static void SetAgentConnectionId(this JobRecord job, AgentConnectionId? agentConnectionId)
        => job.AgentConnectionId = agentConnectionId?.IdValue;

    public static HostId? GetHostId(this JobRecord job)
        => string.IsNullOrEmpty(job.HostId) || string.IsNullOrEmpty(job.HostDisplayName)
            ? null
            : HostId.Recover(job.HostDisplayName!, job.HostId!);

    public static void SetHostId(this JobRecord job, HostId? hostId)
    {
        job.HostId = hostId?.IdValue;
        job.HostDisplayName = hostId?.HostDisplayName;
    }

    public static bool IsValid(this JobRecord job) => JobMasterStringUtils.IsValidForSegment(job.ClusterId);

    // ---- helpers ---------------------------------------------------------------------------------

    public static void SetVersion(this JobRecord job, string version) => job.Version = version;

    public static void ReassignToCluster(this JobRecord job, string clusterId) => job.ClusterId = clusterId;

    public static DateTime GetSafeNextPlanExecutionAt(this JobRecord job) => job.NextPlanExecutionAt ?? job.ScheduledAt;

    public static Job ToJob(this JobRecord job) => Job.FromModel(job);

    // Never includes MsgData / Metadata content (user data); their sizes only.
    public static string ToLogSummary(this JobRecord job)
    {
        return $"Id:{job.Id.ToBase64()} JobDefinitionId:{job.JobDefinitionId} Status:{job.Status} Priority:{job.Priority} " +
               $"NumberOfFailures:{job.NumberOfFailures} ScheduledAt:{job.ScheduledAt:O} BucketId:{job.BucketId} " +
               $"MsgDataLength:{job.MsgData.Length} MetadataLength:{job.Metadata?.Length ?? 0}";
    }

    // ---- transitions -----------------------------------------------------------------------------

    public static void AssignToBucket(this JobRecord job, BucketRecord bucketModel)
    {
        AssignBucket(job, bucketModel);
        job.Status = JobRecordStatus.InBucket;
        job.RefreshDeadline(JobMasterConstants.JobProcessDeadlineDefaultDuration);
    }

    public static void AssignSavePendingJobToBucket(this JobRecord job, BucketRecord bucketModel)
    {
        AssignBucket(job, bucketModel);
        job.Status = JobRecordStatus.PendingSave;
    }

    private static void AssignBucket(JobRecord job, BucketRecord bucketModel)
    {
        if (!bucketModel.CanAssign())
        {
            throw new InvalidOperationException("invalid bucketId or agentConnectionId or agentWorkerId");
        }

        job.SetAgentConnectionId(bucketModel.GetAgentConnectionId());
        job.AgentWorkerId = bucketModel.AgentWorkerId;
        job.BucketId = bucketModel.Id;
        job.SetHostId(bucketModel.GetHostId());
    }

    public static bool Onboard(this JobRecord job)
    {
        if (!job.Status.IsPreExecutionBucketStatus())
        {
            return false;
        }

        job.Status = JobRecordStatus.Onboarded;
        return true;
    }

    public static bool Enqueue(this JobRecord job)
    {
        if (!job.Status.IsPreExecutionBucketStatus())
        {
            return false;
        }

        job.Status = JobRecordStatus.Queued;
        return true;
    }

    public static void MarkAsHeldOnMaster(this JobRecord job)
    {
        if (job.NextPlanExecutionAt is null)
        {
            job.NextPlanExecutionAt = job.ScheduledAt > DateTime.UtcNow ? job.ScheduledAt : DateTime.UtcNow;
        }

        job.AgentConnectionId = null;
        job.BucketId = null;
        job.AgentWorkerId = null;
        job.ProcessDeadline = null;
        job.PartitionLockId = null;
        job.PartitionLockExpiresAt = null;
        job.Status = JobRecordStatus.OnMaster;
    }

    public static bool IsWithinOnboardingWindow(this JobRecord job, TimeSpan? extraWindow = null)
    {
        var window = JobMasterConstants.ClockSkewPadding + JobMasterConstants.OnBoardingWindow;
        if (extraWindow.HasValue)
        {
            window += extraWindow.Value;
        }

        return job.GetSafeNextPlanExecutionAt() <= DateTime.UtcNow.Add(window);
    }

    public static bool TryToCancel(this JobRecord job, bool ignoreOnBoarding = false)
    {
        if (job.Status != JobRecordStatus.OnMaster && job.Status != JobRecordStatus.InBucket)
            return false;

        if (job.IsWithinOnboardingWindow(TimeSpan.FromSeconds(5)) && !ignoreOnBoarding)
            return false;

        job.Status = JobRecordStatus.Cancelled;
        job.ProcessDeadline = null;
        job.NextPlanExecutionAt = null;
        job.FinalizedAt = DateTime.UtcNow;
        return true;
    }

    // Cancelled before it reached master (still PendingSave on the agent transport), so no worker has it yet.
    public static void MarkAsCancelledBeforeSave(this JobRecord job)
    {
        job.AgentConnectionId = null;
        job.BucketId = null;
        job.AgentWorkerId = null;
        job.ProcessDeadline = null;
        job.NextPlanExecutionAt = null;
        job.PartitionLockId = null;
        job.PartitionLockExpiresAt = null;
        job.Status = JobRecordStatus.Cancelled;
        job.FinalizedAt = DateTime.UtcNow;
    }

    public static void DelayNextExecutionPlan(this JobRecord job, TimeSpan delay)
    {
        var baseDate = job.ScheduledAt > DateTime.UtcNow ? job.ScheduledAt : DateTime.UtcNow;
        job.NextPlanExecutionAt = baseDate.Add(delay);
    }

    public static void AdvanceNextExecutionPlan(this JobRecord job, TimeSpan advance)
    {
        var advanced = job.GetSafeNextPlanExecutionAt() - advance;
        job.NextPlanExecutionAt = advanced > job.ScheduledAt ? advanced : job.ScheduledAt;
    }

    public static bool HasRetriesLeft(this JobRecord job) => job.NumberOfFailures < job.MaxNumberOfRetries;

    // The delay comes from the cluster's retry settings (JobRetryDecider), at least JobMasterLimits.MinRetryDelay.
    public static void ScheduleRetry(this JobRecord job, TimeSpan delay)
    {
        job.DelayNextExecutionPlan(delay);
        job.ProcessDeadline = null;
        job.Status = JobRecordStatus.OnMaster;
        job.AgentConnectionId = null;
        job.AgentWorkerId = null;
        job.BucketId = null;
        job.NumberOfFailures++;
        job.FinalizedAt = DateTime.UtcNow;
    }

    public static void MarkAsFailed(this JobRecord job)
    {
        job.Status = JobRecordStatus.Failed;
        job.AgentConnectionId = null;
        job.AgentWorkerId = null;
        job.BucketId = null;
        job.ProcessDeadline = null;
        job.NextPlanExecutionAt = null;
        job.PartitionLockId = null;
        job.PartitionLockExpiresAt = null;
        job.NumberOfFailures++;
        job.FinalizedAt = DateTime.UtcNow;
    }

    public static void MarkAsSucceeded(this JobRecord job)
    {
        job.Status = JobRecordStatus.Succeeded;
        job.FinalizedAt = DateTime.UtcNow;
        job.AgentConnectionId = null;
        job.AgentWorkerId = null;
        job.BucketId = null;
        job.ProcessDeadline = null;
        job.NextPlanExecutionAt = null;
        job.PartitionLockId = null;
        job.PartitionLockExpiresAt = null;
    }

    public static void Reschedule(this JobRecord job, DateTime scheduledAt)
    {
        if (!job.Status.IsFinalStatus())
        {
            throw new ArgumentException("Job must be succeeded, failed or cancelled.");
        }

        if (job.Status == JobRecordStatus.Processing)
        {
            throw new ArgumentException("Job is already running.");
        }

        job.Status = JobRecordStatus.OnMaster;
        job.ScheduledAt = scheduledAt;
        job.NextPlanExecutionAt = scheduledAt;
        job.AgentConnectionId = null;
        job.BucketId = null;
        job.AgentWorkerId = null;
        job.ProcessDeadline = null;
        job.NumberOfFailures = 0;
    }

    public static bool CanReschedule(this JobRecord job)
    {
        if (!job.Status.IsFinalStatus() || job.Status == JobRecordStatus.Processing)
        {
            return false;
        }

        return !job.IsWithinOnboardingWindow(TimeSpan.FromSeconds(5));
    }

    public static JobExecutionRecord ProcessingStarted(this JobRecord job)
    {
        job.Status = JobRecordStatus.Processing;
        job.ProcessStartedAt = DateTime.UtcNow;
        job.RefreshDeadline(job.Timeout + TimeSpan.FromMinutes(1));

        var execution = JobExecutionRecords.New(job.ClusterId);
        execution.JobId = job.Id;
        execution.StartedAt = DateTime.UtcNow;
        execution.AgentConnectionId = job.AgentConnectionId;
        execution.AgentWorkerId = job.AgentWorkerId;
        execution.BucketId = job.BucketId;
        execution.HostId = job.HostId;
        execution.HostDisplayName = job.HostDisplayName;
        return execution;
    }

    /// <summary>
    /// Returns <c>true</c> if the job's ProcessDeadline is within the early-warning window
    /// (<c>ProcessDeadline &lt; UtcNow + <see cref="JobMasterConstants.ProcessDeadlineEarlyWarning"/></c>).
    /// Fires slightly before the hard deadline to give callers a chance to skip or defer
    /// before <c>HeldOnMasterDeadlineTimeoutJobsRunner</c> bulk-recovers the job.
    /// </summary>
    public static bool ExceedProcessDeadline(this JobRecord job)
    {
        return job.ProcessDeadline.HasValue &&
               job.ProcessDeadline.Value < DateTime.UtcNow.Add(JobMasterConstants.ProcessDeadlineEarlyWarning);
    }

    public static void RefreshDeadline(this JobRecord job, TimeSpan processDeadlineDuration)
    {
        var safeNext = job.GetSafeNextPlanExecutionAt();
        job.ProcessDeadline = safeNext < DateTime.UtcNow
            ? DateTime.UtcNow.Add(processDeadlineDuration)
            : safeNext.Add(processDeadlineDuration);
    }
}
