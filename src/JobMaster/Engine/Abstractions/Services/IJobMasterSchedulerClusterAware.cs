using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Services;

internal interface IJobMasterSchedulerClusterAware : IJobMasterClusterAwareService
{
    // Schedule*: the bucket it was handed to on the agent transport, or null when it was stored on master.
    BucketRecord? Schedule(RecurringScheduleRecord rawModel);
    BucketRecord? Schedule(JobRecord job);

    Task<BucketRecord?> ScheduleAsync(RecurringScheduleRecord rawModel);
    Task<BucketRecord?> ScheduleAsync(JobRecord job);
    Task BulkScheduleAsync(List<JobRecord> jobs);

    // ConfirmOnMaster: saves each model on master (held on master / active) if it isn't there yet.
    Task ConfirmJobsOnMasterAsync(IList<JobRecord> jobs);
    Task ConfirmRecurringSchedulesOnMasterAsync(IList<RecurringScheduleRecord> schedules);
    // Receipt cancel: saves the model on master already cancelled if it isn't there yet. false = already on master.
    Task<bool> InsertCancelledJobAsync(JobRecord job);
    Task<bool> InsertCancelledRecurringScheduleAsync(RecurringScheduleRecord schedule);
    Task<bool> CancelJobAsync(Guid jobId);
    bool CancelJob(Guid jobId);
    // Only for a job too late to cancel and not ended: sends the abort signal. Accepted = requested, never guaranteed.
    Task<JobAbortResult> TryAbortJobAsync(Guid jobId);
    JobAbortResult TryAbortJob(Guid jobId);
    Task<bool> CancelRecurringAsync(Guid recurringScheduleId);
    bool CancelRecurring(Guid recurringScheduleId);
    Task<bool> RescheduleAsync(Guid jobId, DateTime scheduledAt);
    bool Reschedule(Guid jobId, DateTime scheduledAt);
}