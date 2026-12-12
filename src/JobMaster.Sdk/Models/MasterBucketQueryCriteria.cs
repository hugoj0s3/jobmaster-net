using JobMaster.Sdk.Models;
namespace JobMaster.Sdk.Models;

public class MasterBucketQueryCriteria
{
    public string? AgentConnectionId { get; set; }
    public JobRecordPriority? Priority { get; set; }
    public BucketRecordStatus? Status { get; set; }
    public IList<BucketRecordStatus> Statuses { get; set; } = new List<BucketRecordStatus>();
    public string? AgentWorkerId { get; set; }
    public string? WorkerLane { get; set; }
    public BucketRecordType? BucketType { get; set; }
    public IList<string> BucketIds { get; set; } = new List<string>();
}
