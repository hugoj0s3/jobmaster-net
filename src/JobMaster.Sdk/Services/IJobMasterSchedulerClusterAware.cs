using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

/// <summary>
/// Schedules and acts on one cluster's jobs and recurring schedules: what the app's <c>IJobMasterScheduler</c> calls
/// for that cluster. Also for callers that build on the Sdk only (e.g. JobMaster.Api): cancel, abort, reschedule.
/// </summary>
public interface IJobMasterSchedulerClusterAware : IJobMasterClusterAwareService
{
    // Schedule*: the bucket it was handed to on the agent transport, or null when it was stored on master.
    BucketRecord? Schedule(RecurringScheduleRecord rawModel);
    BucketRecord? Schedule(JobRecord job);

    Task<BucketRecord?> ScheduleAsync(RecurringScheduleRecord rawModel);
    Task<BucketRecord?> ScheduleAsync(JobRecord job);
    Task BulkScheduleAsync(List<JobRecord> jobs);

    /// <summary>
    /// Builds a one-time job from <paramref name="request"/> and schedules it, with the same checks as the app's
    /// scheduler. Returns the job as saved: its <see cref="JobRecord.BucketId"/> is <c>null</c> when it was stored on
    /// master, and set when it was handed to a bucket.
    /// </summary>
    /// <exception cref="ArgumentException">
    /// An empty definition ID, a timeout of zero or less, negative retries, or a message over the cluster's size limit.
    /// </exception>
    /// <exception cref="InvalidOperationException">The priority is disabled on the cluster, or the cluster is archived.</exception>
    Task<JobRecord> ScheduleJobAsync(JobScheduleRequestRecord request);

    /// <summary>
    /// Builds a dynamic recurring schedule from <paramref name="request"/> and saves it, with the same checks as the
    /// app's scheduler. Returns the schedule as saved: its <see cref="RecurringScheduleRecord.BucketId"/> is
    /// <c>null</c> when it was stored on master, and set when it was handed to a bucket.
    /// </summary>
    /// <exception cref="ArgumentException">
    /// An empty definition ID, an unknown recurrence type or an invalid expression, a timeout of zero or less,
    /// negative retries, an end not after the start, or a message over the cluster's size limit.
    /// </exception>
    /// <exception cref="InvalidOperationException">The priority is disabled on the cluster, or the cluster is archived.</exception>
    Task<RecurringScheduleRecord> ScheduleRecurringAsync(RecurringScheduleRequestRecord request);

    // ConfirmOnMaster: saves each model on master (held on master / active) if it isn't there yet.
    Task ConfirmJobsOnMasterAsync(IList<JobRecord> jobs);
    Task ConfirmRecurringSchedulesOnMasterAsync(IList<RecurringScheduleRecord> schedules);
    // Receipt cancel: saves the model on master already cancelled if it isn't there yet. false = already on master.
    Task<bool> InsertCancelledJobAsync(JobRecord job);
    Task<bool> InsertCancelledRecurringScheduleAsync(RecurringScheduleRecord schedule);

    /// <summary>
    /// Cancels the one-time job. <c>false</c> when it isn't found on master, or can't be cancelled anymore: it's
    /// running or finished, or due to start too soon and a worker may already have it.
    /// </summary>
    Task<bool> CancelJobAsync(Guid jobId);

    /// <inheritdoc cref="CancelJobAsync"/>
    bool CancelJob(Guid jobId);

    /// <summary>
    /// Asks the worker running the job to abort it. Only for a job too late to cancel and not ended; see
    /// <see cref="JobAbortRecordResult"/>. Accepted = requested, never guaranteed.
    /// </summary>
    Task<JobAbortRecordResult> TryAbortJobAsync(Guid jobId);

    /// <inheritdoc cref="TryAbortJobAsync"/>
    JobAbortRecordResult TryAbortJob(Guid jobId);

    /// <summary>
    /// Cancels the recurring schedule, stopping future runs. <c>false</c> when it isn't found on master or had already
    /// ended.
    /// </summary>
    Task<bool> CancelRecurringAsync(Guid recurringScheduleId);

    /// <inheritdoc cref="CancelRecurringAsync"/>
    bool CancelRecurring(Guid recurringScheduleId);

    /// <summary>
    /// Runs a finished one-time job again at <paramref name="scheduledAt"/> (UTC). <c>false</c> when it isn't found on
    /// master or hasn't finished.
    /// </summary>
    /// <exception cref="ArgumentException">
    /// <paramref name="scheduledAt"/> is less than 5 seconds after the job's previous scheduled time.
    /// </exception>
    /// <exception cref="InvalidOperationException">The cluster is archived.</exception>
    Task<bool> RescheduleAsync(Guid jobId, DateTime scheduledAt);

    /// <inheritdoc cref="RescheduleAsync"/>
    bool Reschedule(Guid jobId, DateTime scheduledAt);
}
