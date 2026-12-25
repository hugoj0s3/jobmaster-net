namespace JobMaster.Sdk.Models;

/// <summary>
/// One entry of a generic record group (cluster configuration, hosts, workers, buckets, heartbeats, and the
/// metadata of jobs and recurring schedules), as stored by the master repository.
/// </summary>
public class GenericRecordEntry
{
    public string ClusterId { get; set; } = string.Empty;

    /// <summary><c>{ClusterId}:{GroupId}:{EntryId}</c>, see <see cref="UniqueId(string, string, string)"/>.</summary>
    public string RecordUniqueId { get; set; } = string.Empty;
    public string EntryId { get; set; } = string.Empty;
    public string GroupId { get; set; } = string.Empty;
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public DateTime? ExpiresAt { get; set; }

    /// <summary>Typed values: the same types <see cref="Serialization.StorageJson.ReadValues"/> returns.</summary>
    public IDictionary<string, object?> Values { get; set; } = new Dictionary<string, object?>();

    /// <summary>Builds an entry from stored values, filling <see cref="RecordUniqueId"/>.</summary>
    public static GenericRecordEntry FromValues(
        string clusterId,
        string groupId,
        string entryId,
        IDictionary<string, object?> values,
        DateTime? expiresAt = null)
    {
        return new GenericRecordEntry
        {
            ClusterId = clusterId,
            RecordUniqueId = UniqueId(clusterId, groupId, entryId),
            GroupId = groupId,
            EntryId = entryId,
            CreatedAt = DateTime.UtcNow,
            ExpiresAt = expiresAt,
            Values = values,
        };
    }

    public static string UniqueId(string clusterId, string groupId, string entryId)
    {
        return $"{clusterId}:{groupId}:{entryId}";
    }

    public static string UniqueId(string clusterId, string groupId, Guid entryId)
    {
        return $"{clusterId}:{groupId}:{entryId:N}";
    }
}

/// <summary>The generic record groups JobMaster uses.</summary>
public static class MasterGenericRecordGroupIds
{
    public const string ClusterConfiguration = "ClusterConfiguration";

    public const string Host = "Host";
    public const string AgentWorker = "AgentWorker";
    public const string Bucket = "Bucket";
    public const string AgentConnection = "AgentConnection"; // Don't store connection string or any sensitive information.

    public const string Sentinel = "Sentinel";
    public const string AgentWorkerHeartbeat = "AgentWorkerHeartbeat";
    public const string AgentConnectionHeartbeat = "AgentConnectionHeartbeat";
    public const string HostHeartbeat = "HostHeartbeat";

    /// <summary>One group per <see cref="SignalType"/>, entry id = the resource's id, so each type loads on its own.</summary>
    public const string JobAbortSignal = "JobAbortSignal";
    public const string WorkerGracefulStopSignal = "WorkerGracefulStopSignal";
    public const string WorkerImmediateStopSignal = "WorkerImmediateStopSignal";

    /// <summary>A job's metadata, entry id = job id (<c>N</c> format). Written by providers that index metadata for queries.</summary>
    public const string JobMetadata = "JobMasterMetadata";

    /// <summary>A recurring schedule's metadata, entry id = schedule id (<c>N</c> format).</summary>
    public const string RecurringScheduleMetadata = "RecurringScheduleMetadata";
}
