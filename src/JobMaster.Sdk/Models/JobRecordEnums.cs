namespace JobMaster.Sdk.Models;

// The SDK's own copies of the job enums, so JobMaster.Sdk never exposes a type from JobMaster and can stay
// hidden from apps. Values match JobMaster's public enums one to one; the engine converts with a plain cast.

/// <summary>Lifecycle status of a stored job. Same values as <c>JobMaster.JobStatus</c>.</summary>
public enum JobRecordStatus
{
    PendingSave = 1,
    OnMaster = 2,
    InBucket = 3,
    Processing = 4,
    Succeeded = 5,
    Queued = 6,
    Failed = 7,
    Cancelled = 8,
    Aborted = 9,
    Onboarded = 10,
}

/// <summary>Priority of a stored job. Same values as <c>JobMaster.JobPriority</c>.</summary>
public enum JobRecordPriority
{
    VeryLow = 1,
    Low = 2,
    Medium = 3,
    High = 4,
    Critical = 5,
}

/// <summary>How a stored job is triggered. Same values as <c>JobMaster.JobTriggerSourceType</c>.</summary>
public enum JobRecordTriggerSourceType
{
    Once = 1,
    StaticRecurring = 2,
    DynamicRecurring = 3,
}
