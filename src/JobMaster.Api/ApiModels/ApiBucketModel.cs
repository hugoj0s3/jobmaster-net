using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;

namespace JobMaster.Api.Models;

/// <summary>Represents a job execution bucket as returned by the API.</summary>
public class ApiBucketModel : ApiClusterBaseModel
{
    /// <summary>Unique identifier of the bucket.</summary>
    public string Id { get; set; } = string.Empty;
    /// <summary>Display name of the bucket.</summary>
    public string Name { get; set; } = string.Empty;
    /// <summary>Identifier of the agent connection that owns this bucket.</summary>
    public string AgentConnectionId { get; set; } = null!;
    /// <summary>Name of the agent connection that owns this bucket.</summary>
    public string AgentConnectionName { get; set; } = null!;
    /// <summary>Identifier of the agent worker assigned to this bucket, if any.</summary>
    public string? AgentWorkerId { get; set; }
    /// <summary>Identifier of the host running the assigned worker, if known.</summary>
    public string? HostId { get; set; }
    /// <summary>Display name of the host running the assigned worker, if known.</summary>
    public string? HostDisplayName { get; set; }
    /// <summary>Repository type identifier for this bucket.</summary>
    public string RepoType { get; set; } = string.Empty;
    /// <summary>Priority level of jobs held in this bucket.</summary>
    public JobPriority Priority { get; set; }
    /// <summary>Current lifecycle status of the bucket.</summary>
    public BucketStatus Status { get; set; }
    /// <summary>UTC timestamp when the bucket was created.</summary>
    public DateTime CreatedAt { get;  set; }
    /// <summary>Worker lane this bucket is dedicated to, or <c>null</c> for the default lane.</summary>
    public string? WorkerLane { get; set; }
    /// <summary>UTC timestamp of the last bucket status change.</summary>
    public DateTime LastStatusChangeAt { get; set; }
    /// <summary>Classification of this bucket (Standard or Fallback).</summary>
    public BucketType BucketType { get; set; }

    internal static ApiBucketModel FromDomain(BucketRecord model)
    {
        return new ApiBucketModel()
        {
            AgentConnectionId = model.AgentConnectionId,
            AgentConnectionName = model.GetAgentConnectionId().Name,
            AgentWorkerId = model.AgentWorkerId,
            HostId = string.IsNullOrEmpty(model.HostId) ? null : model.HostId,
            HostDisplayName = string.IsNullOrEmpty(model.HostId) ? null : model.HostDisplayName,
            Priority = model.Priority.ToPublic(),
            Status = model.Status.ToPublic(),
            WorkerLane = model.WorkerLane,
            Id = model.Id,
            Name = model.Name,
            CreatedAt = model.CreatedAt,
            LastStatusChangeAt = model.LastStatusChangeAt,
            BucketType = model.BucketType.ToPublic(),
            ClusterId = model.ClusterId,
            RepoType = model.RepoType,
        };
    }
}