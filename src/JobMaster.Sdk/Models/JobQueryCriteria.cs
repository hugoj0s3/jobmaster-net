namespace JobMaster.Sdk.Models;

/// <summary>Filters, paging and sorting for querying jobs.</summary>
public class JobQueryCriteria
{
    public JobRecordStatus? Status { get; set; }
    public IList<JobRecordStatus> Statuses { get; set; } = new List<JobRecordStatus>();

    public JobRecordPriority? Priority { get; set; }
    
    public DateTime? NextPlanExecutionAtTo { get; set; }
    public DateTime? NextPlanExecutionAtFrom { get; set; }
    
    
    public DateTime? ScheduledFrom { get; set; }
    public DateTime? ScheduledTo { get; set; }
    
    public DateTime? ProcessDeadlineTo { get; set; }
    public IList<JobRecordTriggerSourceType> TriggerSourceTypes { get; set; } = new List<JobRecordTriggerSourceType>();
    public IList<Guid> SourceIds { get; set; } = new List<Guid>();
    public Guid? SourceId { get; set; }
    
    public IList<GenericRecordValueFilter> MetadataFilters { get; set; } = new List<GenericRecordValueFilter>();
    public string? JobDefinitionId { get; set; }
    public string? WorkerLane { get; set; }
    
    public string? WorkerId { get; set; }
    public string? AgentConnectionId { get; set; }
    public string? HostId { get; set; }
    public string? BucketId { get; set; }
    
    public IList<string> ExcludeBucketIds { get; set; } = new List<string>();
    
    public IList<Guid> JobIds { get; set; } = new List<Guid>();
    
    public int CountLimit { get; set; } = 100;
    public int Offset { get; set; }
    
    public IList<Guid> ExcludeJobIds { get; set; } = new List<Guid>();
    
    public SortByCriteria? SortBy { get; set; }
}