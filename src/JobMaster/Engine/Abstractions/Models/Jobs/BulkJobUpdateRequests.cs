using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Models.Jobs;

/// <summary>The bulk updates the engine issues. The SDK only defines the shape (<see cref="BulkJobUpdateRequest"/>).</summary>
internal static class BulkJobUpdateRequests
{
    public static BulkJobUpdateRequest Cancel(IList<Guid> jobIds)
    {
        var excludeStatuses = JobStatusUtil.GetFinalStatuses().ToRecord();
        excludeStatuses.Add(JobRecordStatus.Processing);

        return new BulkJobUpdateRequest(jobIds,
        [
            new(JobRecordField.Status, JobRecordStatus.Cancelled),
            new(JobRecordField.AgentConnectionId, null),
            new(JobRecordField.AgentWorkerId, null),
            new(JobRecordField.BucketId, null),
        ], excludeStatuses);
    }

    /// <summary>
    /// Clears only the partition lock fields (no Status/BucketId/AgentConnectionId reset -- these jobs are still
    /// OnMaster and keep that assignment, they're just being made re-acquirable again).
    /// </summary>
    public static BulkJobUpdateRequest ReleasePartitionLock(IList<Guid> jobIds)
        => new(jobIds,
        [
            new(JobRecordField.PartitionLockId, null),
            new(JobRecordField.PartitionLockExpiresAt, null),
        ]);

    /// <summary>
    /// Moves the jobs back to master. Skips jobs already on master and jobs in a final status (a stale message or a
    /// late compensation must never revive a finished job); <c>Processing</c> is not skipped (deadline recovery).
    /// </summary>
    public static BulkJobUpdateRequest HeldOnMaster(IList<Guid> jobIds)
    {
        var excludeStatuses = JobStatusUtil.GetFinalStatuses().ToRecord();
        excludeStatuses.Add(JobRecordStatus.OnMaster);

        return new BulkJobUpdateRequest(jobIds,
        [
            new(JobRecordField.Status, JobRecordStatus.OnMaster),
            new(JobRecordField.AgentConnectionId, null),
            new(JobRecordField.AgentWorkerId, null),
            new(JobRecordField.BucketId, null),
            new(JobRecordField.ProcessDeadline, null),
            new(JobRecordField.PartitionLockId, null),
            new(JobRecordField.PartitionLockExpiresAt, null),
        ], excludeStatuses);
    }
}
