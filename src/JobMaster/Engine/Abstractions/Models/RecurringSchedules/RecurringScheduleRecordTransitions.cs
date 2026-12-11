using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Models;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Models.RecurringSchedules;

/// <summary>
/// The engine's state rules for a recurring schedule. <see cref="RecurringScheduleRecord"/> is plain data from the
/// SDK; every transition (and the typed views of its string ids) lives here.
/// </summary>
internal static class RecurringScheduleRecordTransitions
{
    private static readonly TimeSpan StaticIdleTimeSpan = TimeSpan.FromMinutes(5);

    // ---- typed views of the string ids ---------------------------------------------------------

    public static AgentConnectionId? GetAgentConnectionId(this RecurringScheduleRecord schedule)
        => string.IsNullOrEmpty(schedule.AgentConnectionId) ? null : new AgentConnectionId(schedule.AgentConnectionId!);

    public static void SetAgentConnectionId(this RecurringScheduleRecord schedule, AgentConnectionId? agentConnectionId)
        => schedule.AgentConnectionId = agentConnectionId?.IdValue;

    public static HostId? GetHostId(this RecurringScheduleRecord schedule)
        => string.IsNullOrEmpty(schedule.HostId) || string.IsNullOrEmpty(schedule.HostDisplayName)
            ? null
            : HostId.Recover(schedule.HostDisplayName!, schedule.HostId!);

    public static void SetHostId(this RecurringScheduleRecord schedule, HostId? hostId)
    {
        schedule.HostId = hostId?.IdValue;
        schedule.HostDisplayName = hostId?.HostDisplayName;
    }

    public static bool IsValid(this RecurringScheduleRecord schedule) => JobMasterStringUtils.IsValidForSegment(schedule.ClusterId);

    // ---- helpers ---------------------------------------------------------------------------------

    public static void SetVersion(this RecurringScheduleRecord schedule, string version) => schedule.Version = version;

    public static void ReassignToCluster(this RecurringScheduleRecord schedule, string clusterId) => schedule.ClusterId = clusterId;

    // Never includes MsgData / Metadata content (user data); their sizes only.
    public static string ToLogSummary(this RecurringScheduleRecord schedule)
    {
        return $"Id:{schedule.Id.ToBase64()} JobDefinitionId:{schedule.JobDefinitionId} Status:{schedule.Status} Type:{schedule.RecurringScheduleType} " +
               $"ExpressionTypeId:{schedule.ExpressionTypeId} BucketId:{schedule.BucketId} HasFailedOnLastPlanExecution:{schedule.HasFailedOnLastPlanExecution} " +
               $"MsgDataLength:{schedule.MsgData.Length} MetadataLength:{schedule.Metadata?.Length ?? 0}";
    }

    // ---- transitions -----------------------------------------------------------------------------

    public static void Active(this RecurringScheduleRecord schedule)
    {
        schedule.Status = RecurringScheduleRecordStatus.Active;
        schedule.BucketId = null;
        schedule.AgentConnectionId = null;
        schedule.AgentWorkerId = null;
    }

    public static void AssignPendingRecurringScheduleToBucket(this RecurringScheduleRecord schedule, BucketModel bucketModel)
    {
        if (bucketModel == null)
        {
            throw new ArgumentNullException(nameof(bucketModel));
        }

        if (!bucketModel.CanAssign())
        {
            throw new InvalidOperationException("invalid bucketId or agentConnectionId or agentWorkerId");
        }

        schedule.Status = RecurringScheduleRecordStatus.PendingSave;
        schedule.BucketId = bucketModel.Id;
        schedule.SetAgentConnectionId(bucketModel.AgentConnectionId);
        schedule.AgentWorkerId = bucketModel.AgentWorkerId;
        schedule.SetHostId(bucketModel.HostId);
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

    public static void UpdateStaticFromDefinition(this RecurringScheduleRecord schedule, StaticRecurringScheduleDefinition definition)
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

        schedule.ExpressionTypeId = definition.CompiledExpr.ExpressionTypeId;
        schedule.Expression = definition.CompiledExpr.Expression;
        schedule.JobDefinitionId = definition.JobDefinitionId;
        schedule.MaxNumberOfRetries = definition.MaxNumberOfRetries;
        schedule.Priority = definition.Priority?.ToRecord();
        schedule.Timeout = definition.Timeout;
        schedule.StartAfter = definition.StartAfter;
        schedule.EndBefore = definition.EndBefore;

        schedule.Metadata = KeyValueBagUtil.Serialize(definition.Metadata);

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
}
