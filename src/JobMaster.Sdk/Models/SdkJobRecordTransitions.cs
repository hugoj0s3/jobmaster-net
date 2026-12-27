using JobMaster.Sdk.Utils;
using JobMaster.Sdk;
using JobMaster.Sdk.Utils.Clock;

namespace JobMaster.Sdk.Models;

/// <summary>State rules for a <see cref="JobRecord"/>.</summary>
public static class SdkJobRecordTransitions
{
    public static bool IsValid(this JobRecord job) => JobMasterStringUtils.IsValidForSegment(job.ClusterId);

    public static void SetVersion(this JobRecord job, string version) => job.Version = version;

    public static void ReassignToCluster(this JobRecord job, string clusterId) => job.ClusterId = clusterId;

    public static DateTime GetSafeNextPlanExecutionAt(this JobRecord job) => job.NextPlanExecutionAt ?? job.ScheduledAt;

    // Never includes MsgData / Metadata content (user data); their sizes only.
    public static string ToLogSummary(this JobRecord job)
    {
        return $"Id:{job.Id.ToBase64()} JobDefinitionId:{job.JobDefinitionId} Status:{job.Status} Priority:{job.Priority} " +
               $"NumberOfFailures:{job.NumberOfFailures} ScheduledAt:{job.ScheduledAt:O} BucketId:{job.BucketId} " +
               $"MsgDataLength:{job.MsgData.Length} MetadataLength:{job.Metadata?.Length ?? 0}";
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
        var window = JobMasterClock.MaxClockSkewPadding + JobMasterConstants.OnBoardingWindow;
        if (extraWindow.HasValue)
        {
            window += extraWindow.Value;
        }

        return job.GetSafeNextPlanExecutionAt() <= DateTime.UtcNow.Add(window);
    }

    // Waiting on master or in a bucket, and not about to be onboarded (5 s margin on the window).
    public static bool CanCancel(this JobRecord job, bool ignoreOnBoarding = false)
    {
        if (job.Status.IsFinalStatus())
            return false;

        if (job.Status != JobRecordStatus.OnMaster && job.Status != JobRecordStatus.InBucket)
            return false;

        if (job.IsWithinOnboardingWindow(TimeSpan.FromSeconds(5)) && !ignoreOnBoarding)
            return false;

        return true;
    }

    // Too late to cancel and not ended yet: only an abort signal can reach it.
    public static bool CanAbort(this JobRecord job)
    {
        if (job.Status.IsFinalStatus())
            return false;

        return !job.CanCancel();
    }

    public static bool TryToCancel(this JobRecord job, bool ignoreOnBoarding = false)
    {
        if (!job.CanCancel(ignoreOnBoarding))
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

    /// <summary>Ended by an abort request: final, not retried, and no failure counted.</summary>
    public static void MarkAsAborted(this JobRecord job)
    {
        job.Status = JobRecordStatus.Aborted;
        job.AgentConnectionId = null;
        job.AgentWorkerId = null;
        job.BucketId = null;
        job.ProcessDeadline = null;
        job.NextPlanExecutionAt = null;
        job.PartitionLockId = null;
        job.PartitionLockExpiresAt = null;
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

        // A mistake in the call, not a state of the job: thrown so the caller fixes the time.
        var earliest = job.ScheduledAt + JobMasterConstants.MinRescheduleShift;
        if (scheduledAt < earliest)
        {
            var message = $"The new time must be at least {JobMasterConstants.MinRescheduleShift.TotalSeconds:0} seconds " +
                          $"after the job's previous scheduled time ({job.ScheduledAt:O}): {earliest:O} or later.";
            throw new ArgumentException(message, nameof(scheduledAt));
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

    // Ended is enough: a job that ended is on no worker, so the onboarding window doesn't matter, and the new time can
    // be in the past (runs as soon as possible). The new time itself is checked by Reschedule, which throws.
    public static bool CanReschedule(this JobRecord job)
    {
        if (!job.Status.IsFinalStatus() || job.Status == JobRecordStatus.Processing)
        {
            return false;
        }

        return true;
    }

    public static JobExecutionRecord ProcessingStarted(this JobRecord job)
    {
        job.Status = JobRecordStatus.Processing;
        job.ProcessStartedAt = DateTime.UtcNow;
        job.RefreshDeadline(job.Timeout + TimeSpan.FromMinutes(1));

        var execution = SdkJobExecutionRecords.New(job.ClusterId);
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

    public static AgentConnectionIdRecord? GetAgentConnectionId(this JobRecord job)
        => string.IsNullOrEmpty(job.AgentConnectionId) ? null : new AgentConnectionIdRecord(job.AgentConnectionId!);

    public static void SetAgentConnectionId(this JobRecord job, AgentConnectionIdRecord? agentConnectionId)
        => job.AgentConnectionId = agentConnectionId?.IdValue;

    public static HostIdRecord? GetHostId(this JobRecord job)
        => string.IsNullOrEmpty(job.HostId) || string.IsNullOrEmpty(job.HostDisplayName)
            ? null
            : HostIdRecord.Recover(job.HostDisplayName!, job.HostId!);

    public static void SetHostId(this JobRecord job, HostIdRecord? hostId)
    {
        job.HostId = hostId?.IdValue;
        job.HostDisplayName = hostId?.HostDisplayName;
    }
}
