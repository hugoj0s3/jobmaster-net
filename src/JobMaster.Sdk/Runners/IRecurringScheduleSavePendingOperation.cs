using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Runners;

/// <summary>
/// Saves <see cref="RecurringScheduleRecord"/>s that arrive in the <c>PendingSave</c> state on master. Created with
/// <see cref="IJobMasterBackgroundAgentWorker.CreateRecurringScheduleSavePendingOperation"/>.
/// </summary>
public interface IRecurringScheduleSavePendingOperation
{
    /// <summary>
    /// Saves one pending-save recurring schedule on master (active, insert-if-not-exists: a schedule already on master
    /// keeps master's copy). Returns whether it is on master now; false means not saved, so the caller keeps its
    /// message.
    /// </summary>
    Task<bool> SaveAsync(RecurringScheduleRecord schedule);

    /// <summary>
    /// Saves leased pending-save recurring schedules on master (active, insert-if-not-exists: a schedule already on
    /// master keeps master's copy) and acks the messages of every schedule now on master. A message not acked
    /// (schedule not confirmed on master) is leased again later. Same for a normal and a draining bucket.
    /// Returns false when a partition failed or a schedule wasn't confirmed on master (the others are still saved), so
    /// the runner counts the tick as failed.
    /// </summary>
    Task<bool> SaveAndAckAsync(BucketRecord currentRunnerBucket, IList<(RecurringScheduleRecord Schedule, string AckKey)> leasedSchedules);
}
