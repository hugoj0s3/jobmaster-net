using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Hosts;

namespace JobMaster.Engine.Abstractions.Models.Buckets;

/// <summary>
/// A bucket as saved in generic records. Renaming or retyping a property changes what is stored; everything outside
/// <c>MasterBucketsService</c> works with <see cref="JobMaster.Sdk.Models.BucketRecord"/> (see <see cref="BucketMapper"/>).
/// </summary>
internal class BucketModel : JobMasterBaseModel
{
    public BucketModel(string clusterId) : base(clusterId)
    {
        CreatedAt = DateTime.UtcNow;
        LastStatusChangeAt = DateTime.UtcNow;
    }
    
    protected BucketModel() {}

    public string Id { get; internal set; } = string.Empty;
    public string Name { get; internal set; } = string.Empty;
    public AgentConnectionIdRecord AgentConnectionId { get; internal set; } = null!;
    public HostIdRecord HostIdRecord { get; internal set; } = null!;
    
    public string? AgentWorkerId { get; internal set; }
    // Saved as RepositoryTypeId before 0.0.14.
    [OptionalRecordKeyNames("RepositoryTypeId")]
    public string RepoType { get; internal set; } = string.Empty;
    public JobPriority Priority { get; internal set; }
    public BucketStatus Status { get; internal set; }
    public DateTime CreatedAt { get; internal set; }
    
    public BucketType BucketType { get; internal set; } = BucketType.Standard;

    
    public string? WorkerLane { get; internal set; }
    
    public DateTime LastStatusChangeAt { get; internal set; }
    
    public DateTime? DeletesAt { get; internal set; }
}
