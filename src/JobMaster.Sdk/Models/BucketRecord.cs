namespace JobMaster.Sdk.Models;

/// <summary>A bucket: a queue of jobs owned by one worker on one agent connection.</summary>
public class BucketRecord : IJobMasterCloneable<BucketRecord>
{
    public string ClusterId { get; set; } = string.Empty;
    public string Id { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public string AgentConnectionId { get; set; } = string.Empty;
    public string HostId { get; set; } = string.Empty;
    public string HostDisplayName { get; set; } = string.Empty;

    /// <summary>The worker that owns the bucket, or <see langword="null"/> while it is lost or waiting to be deleted.</summary>
    public string? AgentWorkerId { get; set; }

    public string RepoType { get; set; } = string.Empty;
    public JobRecordPriority Priority { get; set; }
    public BucketRecordStatus Status { get; set; }
    public DateTime CreatedAt { get; set; }
    public BucketRecordType BucketType { get; set; } = BucketRecordType.Standard;
    public string? WorkerLane { get; set; }
    public DateTime LastStatusChangeAt { get; set; }
    public DateTime? DeletesAt { get; set; }

    public BucketRecord Clone() => RecordCloneMapper.Clone(this);
}

/// <summary>Where a bucket is in its life cycle. Same values as JobMaster's public <c>BucketStatus</c>.</summary>
public enum BucketRecordStatus
{
    Active = 1,
    Completing = 2,
    ReadyToDrain = 3,
    Draining = 4,
    Lost = 5,
    ReadyToDelete = 6,
}

/// <summary>The kind of bucket. Same values as JobMaster's public <c>BucketType</c>.</summary>
public enum BucketRecordType
{
    Standard = 1,
    Fallback = 2,
}
