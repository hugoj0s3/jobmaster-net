using JobMaster.Sdk.Models;

namespace JobMaster.Api.Models;

// The API's own copies of JobMaster's enums, so JobMaster.Api builds on JobMaster.Sdk only. Same names and values as
// JobMaster's enums: the OpenAPI schema names and the JSON values stay the same.

/// <summary>Execution priority of a job.</summary>
internal enum JobPriority
{
    /// <summary>Lowest priority.</summary>
    VeryLow = 1,
    /// <summary>Low priority.</summary>
    Low = 2,
    /// <summary>Standard priority.</summary>
    Medium = 3,
    /// <summary>High priority.</summary>
    High = 4,
    /// <summary>Highest priority.</summary>
    Critical = 5,
}

/// <summary>Where a job is in its lifecycle.</summary>
internal enum JobStatus
{
    /// <summary>Created by an app, not saved to master yet (usually for a few seconds).</summary>
    PendingSave = 1,
    /// <summary>Saved on master, waiting to be assigned to a bucket.</summary>
    OnMaster = 2,
    /// <summary>Assigned to a bucket, waiting for its time.</summary>
    InBucket = 3,
    /// <summary>Accepted by a worker, held in memory shortly before its time.</summary>
    Onboarded = 10,
    /// <summary>Waiting for a free slot on the worker.</summary>
    Queued = 6,
    /// <summary>Running.</summary>
    Processing = 4,
    /// <summary>Finished successfully. Final.</summary>
    Succeeded = 5,
    /// <summary>Failed and won't be retried. Final.</summary>
    Failed = 7,
    /// <summary>Cancelled before it ran. Final.</summary>
    Cancelled = 8,
    /// <summary>Stopped while it ran. Final.</summary>
    Aborted = 9,
}

/// <summary>How a job is triggered.</summary>
internal enum JobTriggerSourceType
{
    /// <summary>Runs once.</summary>
    Once = 1,
    /// <summary>Created by a static recurring schedule (declared in code).</summary>
    StaticRecurring = 2,
    /// <summary>Created by a dynamic recurring schedule (created at runtime).</summary>
    DynamicRecurring = 3,
}

/// <summary>What a cluster does.</summary>
internal enum ClusterMode
{
    /// <summary>Normal operation: schedules and runs jobs.</summary>
    Active = 1,
    /// <summary>Moving its work to another cluster: starts no new jobs.</summary>
    Migrating = 2,
    /// <summary>Kept for its history: accepts no new jobs.</summary>
    Archived = 3,
}

/// <summary>What a worker does in the cluster.</summary>
internal enum AgentWorkerMode
{
    /// <summary>Everything: assigns jobs to buckets, runs them, drains lost buckets.</summary>
    Full = 1,
    /// <summary>Runs jobs only.</summary>
    Execution = 2,
    /// <summary>Drains lost buckets only.</summary>
    Drain = 3,
    /// <summary>Assigns jobs to buckets and assigns lost buckets for draining; runs no jobs.</summary>
    Coordinator = 4,
}

/// <summary>Where a bucket is in its lifecycle.</summary>
internal enum BucketStatus
{
    /// <summary>Accepting new jobs.</summary>
    Active = 1,
    /// <summary>Winding down: jobs not started yet go back to master.</summary>
    Completing = 2,
    /// <summary>Idle, waiting to be drained.</summary>
    ReadyToDrain = 3,
    /// <summary>Its remaining jobs are being moved back to master.</summary>
    Draining = 4,
    /// <summary>Its worker stopped unexpectedly; waiting to be drained.</summary>
    Lost = 5,
    /// <summary>Empty, about to be deleted.</summary>
    ReadyToDelete = 6,
}

/// <summary>Kind of bucket.</summary>
internal enum BucketType
{
    /// <summary>A normal bucket.</summary>
    Standard = 1,
    /// <summary>A temporary bucket used when no standard bucket is available.</summary>
    Fallback = 2,
}

/// <summary>Where a recurring schedule is in its lifecycle.</summary>
internal enum RecurringScheduleStatus
{
    /// <summary>Created, not saved to master yet.</summary>
    PendingSave = 1,
    /// <summary>Creating jobs.</summary>
    Active = 2,
    /// <summary>Cancelled.</summary>
    Canceled = 3,
    /// <summary>Stopped on its own: no occurrences left, or a static schedule no running app declares anymore.</summary>
    Inactive = 4,
    /// <summary>Reached its end.</summary>
    Completed = 5,
}

/// <summary>How a recurring schedule is defined.</summary>
internal enum RecurringScheduleType
{
    /// <summary>Declared in code and registered at startup.</summary>
    Static = 2,
    /// <summary>Created at runtime.</summary>
    Dynamic = 3,
}

/// <summary>Converts the storage enums of JobMaster.Sdk to the API's (same values, so a cast) and back.</summary>
internal static class ApiEnumMappings
{
    public static JobPriority ToApi(this JobRecordPriority value) => (JobPriority)value;
    public static JobRecordPriority ToRecord(this JobPriority value) => (JobRecordPriority)value;

    public static JobStatus ToApi(this JobRecordStatus value) => (JobStatus)value;
    public static JobRecordStatus ToRecord(this JobStatus value) => (JobRecordStatus)value;

    public static JobTriggerSourceType ToApi(this JobRecordTriggerSourceType value) => (JobTriggerSourceType)value;
    public static JobRecordTriggerSourceType ToRecord(this JobTriggerSourceType value) => (JobRecordTriggerSourceType)value;

    public static ClusterMode ToApi(this ClusterConfigurationRecordMode value) => (ClusterMode)value;

    public static AgentWorkerMode ToApi(this AgentWorkerRecordMode value) => (AgentWorkerMode)value;
    public static AgentWorkerRecordMode ToRecord(this AgentWorkerMode value) => (AgentWorkerRecordMode)value;

    public static BucketStatus ToApi(this BucketRecordStatus value) => (BucketStatus)value;
    public static BucketRecordStatus ToRecord(this BucketStatus value) => (BucketRecordStatus)value;

    public static BucketType ToApi(this BucketRecordType value) => (BucketType)value;
    public static BucketRecordType ToRecord(this BucketType value) => (BucketRecordType)value;

    public static RecurringScheduleStatus ToApi(this RecurringScheduleRecordStatus value) => (RecurringScheduleStatus)value;
    public static RecurringScheduleRecordStatus ToRecord(this RecurringScheduleStatus value) => (RecurringScheduleRecordStatus)value;

    public static RecurringScheduleType ToApi(this RecurringScheduleRecordType value) => (RecurringScheduleType)value;
    public static RecurringScheduleRecordType ToRecord(this RecurringScheduleType value) => (RecurringScheduleRecordType)value;
}
