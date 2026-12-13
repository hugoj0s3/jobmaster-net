namespace JobMaster.Sdk.Models;

/// <summary>Status rules for the record enums.</summary>
public static class SdkRecordEnumExtensions
{
    private static readonly JobRecordStatus[] FinalJobStatuses =
    {
        JobRecordStatus.Succeeded,
        JobRecordStatus.Failed,
        JobRecordStatus.Cancelled,
        JobRecordStatus.Aborted,
    };

    private static readonly JobRecordStatus[] BucketJobStatuses =
    {
        JobRecordStatus.InBucket,
        JobRecordStatus.Onboarded,
        JobRecordStatus.Queued,
        JobRecordStatus.Processing,
    };

    private static readonly JobRecordStatus[] PreExecutionBucketJobStatuses =
    {
        JobRecordStatus.InBucket,
        JobRecordStatus.Onboarded,
        JobRecordStatus.Queued,
    };

    /// <summary>The statuses a job ends in: succeeded, failed, cancelled or aborted.</summary>
    public static IList<JobRecordStatus> GetFinalStatuses() => FinalJobStatuses.ToList();

    public static bool IsFinalStatus(this JobRecordStatus status) => FinalJobStatuses.Contains(status);

    /// <summary>Job is assigned to a bucket (has BucketId set), including actively running ones.</summary>
    public static bool IsBucketStatus(this JobRecordStatus status) => BucketJobStatuses.Contains(status);

    /// <summary>Job is in a bucket but not yet executing — eligible for transitions (onboard, enqueue, flush).</summary>
    public static bool IsPreExecutionBucketStatus(this JobRecordStatus status) => PreExecutionBucketJobStatuses.Contains(status);

    public static bool IsRecurringTrigger(this JobRecordTriggerSourceType type)
        => type == JobRecordTriggerSourceType.StaticRecurring || type == JobRecordTriggerSourceType.DynamicRecurring;

    /// <summary>Canceled, completed or inactive: the schedule generates no further jobs.</summary>
    public static bool IsFinalStatus(this RecurringScheduleRecordStatus status)
        => status == RecurringScheduleRecordStatus.Canceled ||
           status == RecurringScheduleRecordStatus.Completed ||
           status == RecurringScheduleRecordStatus.Inactive;

    public static bool IsCanceledOrInactive(this RecurringScheduleRecordStatus status)
        => status == RecurringScheduleRecordStatus.Canceled ||
           status == RecurringScheduleRecordStatus.Inactive;
}
