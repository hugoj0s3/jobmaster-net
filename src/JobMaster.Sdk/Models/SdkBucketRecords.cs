using JobMaster.Sdk.Utils;
using JobMaster.Sdk;

namespace JobMaster.Sdk.Models;

/// <summary>Status transitions and checks for a <see cref="BucketRecord"/>.</summary>
public static class SdkBucketRecords
{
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

    private static bool CanTransitionStatusNow(this BucketRecord bucket)
    {
        return DateTime.UtcNow.Subtract(bucket.LastStatusChangeAt) > JobMasterConstants.MinBucketStatusTransitionInterval;
    }

    public static AgentConnectionIdRecord GetAgentConnectionId(this BucketRecord bucket) => new(bucket.AgentConnectionId);

    /// <summary>The bucket's host, or <see langword="null"/> when none is recorded.</summary>
    public static HostIdRecord? GetHostId(this BucketRecord bucket)
        => string.IsNullOrEmpty(bucket.HostId) ? null : HostIdRecord.Recover(bucket.HostDisplayName, bucket.HostId);

    public static bool IsStandaloneBucket(this BucketRecord bucket, string clusterDefinitionClusterId)
    {
        return bucket.ClusterId == clusterDefinitionClusterId
               && bucket.GetAgentConnectionId().Name == JobMasterConstants.StandaloneAgentConnName;
    }
}
