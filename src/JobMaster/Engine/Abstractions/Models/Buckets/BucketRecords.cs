using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Models.Buckets;

/// <summary>Engine behaviour for <see cref="BucketRecord"/>: the status transitions and the typed ids.</summary>
internal static class BucketRecords
{
    public static AgentConnectionId GetAgentConnectionId(this BucketRecord bucket) => new(bucket.AgentConnectionId);

    /// <summary>The bucket's host, or <see langword="null"/> when none is recorded.</summary>
    public static HostId? GetHostId(this BucketRecord bucket)
        => string.IsNullOrEmpty(bucket.HostId) ? null : HostId.Recover(bucket.HostDisplayName, bucket.HostId);

    public static bool IsValid(this BucketRecord bucket)
    {
        // "{ClusterId}", so Id starts with "{ClusterId}." and may have 3+ segments.
        if (string.IsNullOrWhiteSpace(bucket.Id) || !bucket.Id.StartsWith($"{bucket.ClusterId}.")) return false;

        return JobMasterStringUtils.IsValidForSegment(bucket.ClusterId)
               && JobMasterStringUtils.IsValidForId(bucket.Id)
               && JobMasterStringUtils.IsValidForId(bucket.Name);
    }

    public static void MarkAsLost(this BucketRecord bucket)
    {
        bucket.Status = BucketRecordStatus.Lost;
        bucket.AgentWorkerId = null;
        bucket.LastStatusChangeAt = DateTime.UtcNow;
    }

    public static void MarkAsCompleting(this BucketRecord bucket)
    {
        if (bucket.Status != BucketRecordStatus.Active || string.IsNullOrEmpty(bucket.AgentWorkerId))
        {
            return;
        }

        bucket.Status = BucketRecordStatus.Completing;
        bucket.LastStatusChangeAt = DateTime.UtcNow;
    }

    public static bool MarkAsDraining(this BucketRecord bucket, string agentWorkerId)
    {
        if (!bucket.CanTransitionStatusNow())
        {
            return false;
        }

        if (bucket.Status != BucketRecordStatus.ReadyToDrain || string.IsNullOrEmpty(bucket.AgentWorkerId))
        {
            return false;
        }

        if (bucket.AgentWorkerId != agentWorkerId)
        {
            return false;
        }

        bucket.AgentWorkerId = agentWorkerId;
        bucket.Status = BucketRecordStatus.Draining;
        bucket.LastStatusChangeAt = DateTime.UtcNow;
        return true;
    }

    public static bool ReadyToDrainFromCompleting(this BucketRecord bucket)
    {
        if (!bucket.CanTransitionStatusNow()) return false;
        if (bucket.Status != BucketRecordStatus.Completing) return false;

        bucket.Status = BucketRecordStatus.ReadyToDrain;
        bucket.LastStatusChangeAt = DateTime.UtcNow;
        return true;
    }

    public static bool ReadyToDrain(this BucketRecord bucket, string agentWorkerId)
    {
        if (!bucket.CanTransitionStatusNow())
        {
            return false;
        }

        if (bucket.Status != BucketRecordStatus.Lost)
        {
            return false;
        }

        bucket.AgentWorkerId = agentWorkerId;
        bucket.Status = BucketRecordStatus.ReadyToDrain;
        bucket.LastStatusChangeAt = DateTime.UtcNow;
        return true;
    }

    public static bool ReadyToDelete(this BucketRecord bucket)
    {
        if (!bucket.CanTransitionStatusNow())
        {
            return false;
        }

        if (bucket.Status != BucketRecordStatus.Draining && bucket.BucketType != BucketRecordType.Fallback)
        {
            return false;
        }

        bucket.Status = BucketRecordStatus.ReadyToDelete;
        bucket.LastStatusChangeAt = DateTime.UtcNow;
        bucket.DeletesAt = DateTime.UtcNow.Add(JobMasterConstants.BucketNoJobsBeforeReadyToDelete);
        bucket.AgentWorkerId = null;
        return true;
    }

    public static bool IsStandaloneBucket(this BucketRecord bucket, string clusterDefinitionClusterId)
    {
        return bucket.ClusterId == clusterDefinitionClusterId
               && bucket.GetAgentConnectionId().Name == JobMasterConstants.StandaloneAgentConnName;
    }

    public static bool CanAssign(this BucketRecord bucket)
    {
        if (string.IsNullOrEmpty(bucket.Id)
            || string.IsNullOrEmpty(bucket.AgentConnectionId)
            || !bucket.GetAgentConnectionId().IsNotNullAndValid()
            || string.IsNullOrEmpty(bucket.AgentWorkerId))
        {
            return false;
        }

        return true;
    }

    private static bool CanTransitionStatusNow(this BucketRecord bucket)
    {
        return DateTime.UtcNow.Subtract(bucket.LastStatusChangeAt) > JobMasterConstants.MinBucketStatusTransitionInterval;
    }
}
