using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;

namespace JobMaster.SqlBase.Models.Jobs;

/// <summary>
/// Conversions between JobRecord/JobExecutionRecord and the SQL-owned persistence DTOs. Each repository
/// family owns its own persistence-shape transform -- this one is SQL's.
/// </summary>
internal static class SqlJobPersistenceConvertUtil
{
    public static JobRecord FromPersistence(SqlJobPersistenceRecord d)
    {
        var m = new JobRecord(d.ClusterId)
        {
            Id = d.Id,
            JobDefinitionId = d.JobDefinitionId,
            TriggerSourceType = (JobRecordTriggerSourceType)d.TriggerSourceType,
            BucketId = d.BucketId,
            AgentConnectionId = d.AgentConnectionId,
            AgentWorkerId = d.AgentWorkerId,
            Priority = (JobRecordPriority)d.Priority,
            ScheduledAt = d.ScheduledAt.AsUtc(),
            NextPlanExecutionAt = d.NextPlanExecutionAt.AsUtc(),
            MsgData = string.IsNullOrEmpty(d.MsgData) ? "{}" : d.MsgData,
            Metadata = d.MetadataJson,
            Status = (JobRecordStatus)d.Status,
            NumberOfFailures = d.NumberOfFailures,
            Timeout = TimeSpan.FromTicks(d.TimeoutTicks),
            MaxNumberOfRetries = d.MaxNumberOfRetries,
            CreatedAt = d.CreatedAt.AsUtc(),
            SourceId = d.SourceId,
            PartitionLockId = d.PartitionLockId,
            PartitionLockExpiresAt = d.PartitionLockExpiresAt.AsUtc(),
            ProcessDeadline = d.ProcessDeadline.AsUtc(),
            ProcessStartedAt = d.ProcessStartedAt.AsUtc(),
            FinalizedAt = d.FinalizedAt.AsUtc(),
            WorkerLane = d.WorkerLane,
            Version = d.Version,
            HostId = d.HostId,
            HostDisplayName = d.HostDisplayName,
        };

        return m;
    }

    public static SqlJobPersistenceRecord ToPersistence(JobRecord m)
    {
        GenericRecordEntry metadataEntry = GenericRecordEntry.FromValues(m.ClusterId, MasterGenericRecordGroupIds.JobMetadata, m.Id.ToString("N"), StorageJson.ReadValues(m.Metadata));

        return new SqlJobPersistenceRecord
        {
            ClusterId = m.ClusterId,
            Id = m.Id,
            JobDefinitionId = m.JobDefinitionId,
            TriggerSourceType = (int)m.TriggerSourceType,
            BucketId = m.BucketId,
            AgentConnectionId = m.AgentConnectionId,
            AgentWorkerId = m.AgentWorkerId,
            Priority = (int)m.Priority,
            ScheduledAt = m.ScheduledAt,
            NextPlanExecutionAt = m.NextPlanExecutionAt,
            MsgData = string.IsNullOrEmpty(m.MsgData) ? "{}" : m.MsgData,
            MetadataJson = string.IsNullOrEmpty(m.Metadata) ? null : m.Metadata,
            Metadata = metadataEntry,
            Status = (int)m.Status,
            NumberOfFailures = m.NumberOfFailures,
            TimeoutTicks = m.Timeout.Ticks,
            MaxNumberOfRetries = m.MaxNumberOfRetries,
            CreatedAt = m.CreatedAt,
            SourceId = m.SourceId,
            PartitionLockId = m.PartitionLockId,
            PartitionLockExpiresAt = m.PartitionLockExpiresAt,
            ProcessDeadline = m.ProcessDeadline,
            ProcessStartedAt = m.ProcessStartedAt,
            FinalizedAt = m.FinalizedAt,
            WorkerLane = m.WorkerLane,
            Version = m.Version,
            HostId = m.HostId,
            HostDisplayName = m.HostDisplayName,
        };
    }

    public static JobExecutionRecord FromPersistence(SqlJobExecutionPersistenceRecord rec) => new()
    {
        ClusterId = rec.ClusterId,
        Id = rec.Id,
        JobId = rec.JobId,
        StartedAt = rec.StartedAt,
        AgentConnectionId = rec.AgentConnectionId,
        AgentWorkerId = rec.AgentWorkerId,
        BucketId = rec.BucketId,
        HostId = rec.HostId,
        HostDisplayName = rec.HostDisplayName,
        FinalizedAt = rec.FinalizedAt,
        OutcomeMessage = rec.OutcomeMessage,
        Outcome = (JobExecutionOutcome)rec.Outcome,
    };
}
