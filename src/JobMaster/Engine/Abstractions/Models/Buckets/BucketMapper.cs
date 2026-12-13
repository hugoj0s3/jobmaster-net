using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Models.Buckets;

/// <summary>Maps the stored <see cref="BucketModel"/> to and from <see cref="BucketRecord"/>.</summary>
internal static class BucketMapper
{
    public static BucketRecord ToRecord(BucketModel model) => new()
    {
        ClusterId = model.ClusterId,
        Id = model.Id,
        Name = model.Name,
        AgentConnectionId = model.AgentConnectionId?.IdValue ?? string.Empty,
        HostId = model.HostIdRecord?.IdValue ?? string.Empty,
        HostDisplayName = model.HostIdRecord?.HostDisplayName ?? string.Empty,
        AgentWorkerId = model.AgentWorkerId,
        RepoType = model.RepositoryTypeId,
        Priority = model.Priority.ToRecord(),
        Status = model.Status.ToRecord(),
        CreatedAt = model.CreatedAt,
        BucketType = model.BucketType.ToRecord(),
        WorkerLane = model.WorkerLane,
        LastStatusChangeAt = model.LastStatusChangeAt,
        DeletesAt = model.DeletesAt,
    };

    public static BucketModel ToModel(BucketRecord record) => new(record.ClusterId)
    {
        Id = record.Id,
        Name = record.Name,
        AgentConnectionId = string.IsNullOrEmpty(record.AgentConnectionId) ? null! : new AgentConnectionIdRecord(record.AgentConnectionId),
        HostIdRecord = string.IsNullOrEmpty(record.HostId) ? null! : HostIdRecord.Recover(record.HostDisplayName, record.HostId),
        AgentWorkerId = record.AgentWorkerId,
        RepositoryTypeId = record.RepoType,
        Priority = record.Priority.ToPublic(),
        Status = record.Status.ToPublic(),
        CreatedAt = record.CreatedAt,
        BucketType = record.BucketType.ToPublic(),
        WorkerLane = record.WorkerLane,
        LastStatusChangeAt = record.LastStatusChangeAt,
        DeletesAt = record.DeletesAt,
    };
}
