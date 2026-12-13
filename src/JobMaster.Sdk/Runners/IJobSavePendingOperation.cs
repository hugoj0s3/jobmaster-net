using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Runners;

/// <summary>
/// Saves <see cref="JobRecord"/>s that arrive in the <c>PendingSave</c> state on master, for normal ingestion and
/// bucket drains, for one bucket. A job is held on master or assigned to a bucket (<see cref="AssignAsync"/>); once
/// inserted, an assigned job is dispatched to that bucket. Created with
/// <see cref="IJobMasterBackgroundAgentWorker.CreateJobSavePendingOperation"/>.
/// </summary>
public interface IJobSavePendingOperation
{
    /// <summary>
    /// Decides where a pending-save job goes and applies it to the job: held on master (past
    /// <paramref name="cutOffDate"/>, or no bucket available; returns null) or assigned to a bucket (returned).
    /// A job in the onboarding window goes to <paramref name="currentRunnerBucket"/> while its engine on this worker
    /// has room: it then starts from memory, with no processing message to write and pull.
    /// </summary>
    Task<BucketRecord?> AssignAsync(BucketRecord? currentRunnerBucket, JobRecord job, DateTime cutOffDate);

    /// <summary>
    /// Saves one pending-save job (already assigned by <see cref="AssignAsync"/>) on master and, if this call inserted
    /// it into a bucket, dispatches it. Returns whether the job is on master now (inserted or already there); false
    /// means not saved, so the caller keeps its message.
    /// </summary>
    Task<bool> SaveAndDispatchAsync(JobRecord job, BucketRecord? targetBucket);

    /// <summary>
    /// Saves leased pending-save jobs on master, acks the messages of every job now on master, then dispatches the
    /// ones this call inserted to the bucket they were assigned to (<paramref name="bucketAssignments"/>; a job not in
    /// it is held on master). A message not acked (job not confirmed on master) is leased again later.
    /// Returns false when a partition failed or a job wasn't confirmed on master (the others are still saved), so the
    /// runner counts the tick as failed.
    /// </summary>
    Task<bool> SaveAndAckAsync(
        BucketRecord currentRunnerBucket,
        IList<(JobRecord Job, string AckKey)> leasedJobs,
        IDictionary<Guid, BucketRecord> bucketAssignments);

    /// <summary>
    /// Holds the jobs of a draining bucket's processing queue on master. A processing job is always on master already,
    /// so this only updates it, and only where master's version still matches the message's copy: a job that changed
    /// since is left as is. Returns false when a partition failed; the job is still on master either way.
    /// </summary>
    Task<bool> HoldDrainedJobsOnMasterAsync(IList<JobRecord> jobs);
}
