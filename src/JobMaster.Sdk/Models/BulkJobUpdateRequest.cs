namespace JobMaster.Sdk.Models;

/// <summary>
/// A partial update applied to many jobs at once: the same values for every job in <see cref="JobIds"/>,
/// skipping jobs whose status is in <see cref="ExcludeStatuses"/>. Providers regenerate the version of every updated job.
/// </summary>
public sealed class BulkJobUpdateRequest
{
    public BulkJobUpdateRequest(IList<Guid> jobIds, IReadOnlyList<BulkJobFieldValue> set, IList<JobRecordStatus>? excludeStatuses = null)
    {
        JobIds = jobIds;
        Set = set;
        ExcludeStatuses = excludeStatuses;
    }

    public IList<Guid> JobIds { get; }
    public IReadOnlyList<BulkJobFieldValue> Set { get; }
    public IList<JobRecordStatus>? ExcludeStatuses { get; }
}

/// <summary>A field of <see cref="JobRecord"/> and the value to write into it.</summary>
public readonly struct BulkJobFieldValue
{
    public BulkJobFieldValue(JobRecordField field, object? value)
    {
        Field = field;
        Value = value;
    }

    public JobRecordField Field { get; }
    public object? Value { get; }
}

/// <summary>The <see cref="JobRecord"/> fields a <see cref="BulkJobUpdateRequest"/> can set.</summary>
public enum JobRecordField
{
    Status = 1,
    AgentConnectionId,
    AgentWorkerId,
    BucketId,
    ProcessDeadline,
    PartitionLockId,
    PartitionLockExpiresAt,
    Priority,
}
