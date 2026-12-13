using JobMaster.Sdk.Utils;

namespace JobMaster.Sdk.Models;

/// <summary>State rules for a <see cref="RecurringScheduleRecord"/>.</summary>
public static class SdkRecurringScheduleRecordTransitions
{
    private static readonly TimeSpan StaticIdleTimeSpan = TimeSpan.FromMinutes(5);

    public static bool IsValid(this RecurringScheduleRecord schedule) => JobMasterStringUtils.IsValidForSegment(schedule.ClusterId);

    public static void SetVersion(this RecurringScheduleRecord schedule, string version) => schedule.Version = version;

    public static void ReassignToCluster(this RecurringScheduleRecord schedule, string clusterId) => schedule.ClusterId = clusterId;

    // Never includes MsgData / Metadata content (user data); their sizes only.
    public static string ToLogSummary(this RecurringScheduleRecord schedule)
    {
        return $"Id:{schedule.Id.ToBase64()} JobDefinitionId:{schedule.JobDefinitionId} Status:{schedule.Status} Type:{schedule.RecurringScheduleType} " +
               $"ExpressionTypeId:{schedule.ExpressionTypeId} BucketId:{schedule.BucketId} HasFailedOnLastPlanExecution:{schedule.HasFailedOnLastPlanExecution} " +
               $"MsgDataLength:{schedule.MsgData.Length} MetadataLength:{schedule.Metadata?.Length ?? 0}";
    }

    public static void Active(this RecurringScheduleRecord schedule)
    {
        schedule.Status = RecurringScheduleRecordStatus.Active;
        schedule.BucketId = null;
        schedule.AgentConnectionId = null;
        schedule.AgentWorkerId = null;
    }

    public static bool TryToCancel(this RecurringScheduleRecord schedule)
    {
        if (schedule.Status.IsFinalStatus())
        {
            return false;
        }

        schedule.Status = RecurringScheduleRecordStatus.Canceled;
        schedule.TerminatedAt = DateTime.UtcNow;
        schedule.ClearAssignment();
        schedule.IsJobCancellationPending = true;

        return true;
    }

    public static void TryInactivate(this RecurringScheduleRecord schedule)
    {
        if (schedule.Status.IsFinalStatus())
        {
            return;
        }

        schedule.Status = RecurringScheduleRecordStatus.Inactive;
        schedule.TerminatedAt = DateTime.UtcNow;
        schedule.ClearAssignment();
        schedule.IsJobCancellationPending = false;
    }

    public static void TryEnded(this RecurringScheduleRecord schedule, DateTime? terminatedAt = null)
    {
        if (schedule.Status.IsFinalStatus())
        {
            return;
        }

        schedule.Status = RecurringScheduleRecordStatus.Inactive;
        schedule.TerminatedAt = terminatedAt ?? DateTime.UtcNow;
        schedule.ClearAssignment();
        schedule.IsJobCancellationPending = false;
    }

    public static void HasCancelJobsFinish(this RecurringScheduleRecord schedule)
    {
        schedule.IsJobCancellationPending = false;
    }

    public static bool IsStaticIdle(this RecurringScheduleRecord schedule, DateTime? baseTime = null)
    {
        // Only static schedules can be idle - dynamic schedules are never idle
        if (schedule.RecurringScheduleType != RecurringScheduleRecordType.Static)
        {
            return false;
        }

        // Static schedule is idle if not active or hasn't been kept alive recently
        if (schedule.Status != RecurringScheduleRecordStatus.Active)
        {
            return true;
        }

        var afterAt = DateTime.UtcNow - StaticIdleTimeSpan;
        if (baseTime.HasValue && afterAt < baseTime)
        {
            afterAt = baseTime.Value;
        }

        return schedule.StaticDefinitionLastEnsured < afterAt;
    }

    public static void UpdateStaticFromDefinition(this RecurringScheduleRecord schedule, StaticRecurringScheduleDefinitionRecord definition)
    {
        if (string.IsNullOrEmpty(schedule.StaticDefinitionId))
        {
            throw new InvalidOperationException("StaticDefinitionId is null");
        }

        if (schedule.RecurringScheduleType != RecurringScheduleRecordType.Static)
        {
            throw new InvalidOperationException("RecurringScheduleType is not Static");
        }

        if (definition.Id != schedule.StaticDefinitionId)
        {
            throw new ArgumentException("Invalid configId", nameof(definition));
        }

        schedule.ExpressionTypeId = definition.ExpressionTypeId;
        schedule.Expression = definition.Expression;
        schedule.JobDefinitionId = definition.JobDefinitionId;
        schedule.MaxNumberOfRetries = definition.MaxNumberOfRetries;
        schedule.Priority = definition.Priority;
        schedule.Timeout = definition.Timeout;
        schedule.StartAfter = definition.StartAfter;
        schedule.EndBefore = definition.EndBefore;

        schedule.Metadata = definition.Metadata;

        schedule.Status = (schedule.EndBefore is null || schedule.EndBefore > DateTime.UtcNow)
            ? RecurringScheduleRecordStatus.Active
            : RecurringScheduleRecordStatus.Inactive;
        schedule.StaticDefinitionLastEnsured = DateTime.UtcNow;

        schedule.WorkerLane = definition.WorkerLane;
    }

    private static void ClearAssignment(this RecurringScheduleRecord schedule)
    {
        schedule.BucketId = null;
        schedule.AgentConnectionId = null;
        schedule.AgentWorkerId = null;
        schedule.PartitionLockId = null;
        schedule.PartitionLockExpiresAt = null;
    }

    public static AgentConnectionIdRecord? GetAgentConnectionId(this RecurringScheduleRecord schedule)
        => string.IsNullOrEmpty(schedule.AgentConnectionId) ? null : new AgentConnectionIdRecord(schedule.AgentConnectionId!);

    public static void SetAgentConnectionId(this RecurringScheduleRecord schedule, AgentConnectionIdRecord? agentConnectionId)
        => schedule.AgentConnectionId = agentConnectionId?.IdValue;

    public static HostIdRecord? GetHostId(this RecurringScheduleRecord schedule)
        => string.IsNullOrEmpty(schedule.HostId) || string.IsNullOrEmpty(schedule.HostDisplayName)
            ? null
            : HostIdRecord.Recover(schedule.HostDisplayName!, schedule.HostId!);

    public static void SetHostId(this RecurringScheduleRecord schedule, HostIdRecord? hostId)
    {
        schedule.HostId = hostId?.IdValue;
        schedule.HostDisplayName = hostId?.HostDisplayName;
    }
}
