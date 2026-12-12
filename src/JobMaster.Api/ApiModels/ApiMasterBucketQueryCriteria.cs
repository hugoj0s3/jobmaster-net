using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Utils;

namespace JobMaster.Api.Models;

/// <summary>Query criteria for filtering and paginating buckets from the master store.</summary>
public class ApiMasterBucketQueryCriteria
{
    /// <summary>Filter by agent connection ID.</summary>
    public string? AgentConnectionId { get; set; }
    /// <summary>Filter by bucket priority.</summary>
    public JobPriority? Priority { get; set; }
    /// <summary>Filter by bucket lifecycle status.</summary>
    public BucketStatus? Status { get; set; }
    /// <summary>Filter by assigned worker ID.</summary>
    public string? AgentWorkerId { get; set; }
    /// <summary>Filter by worker lane.</summary>
    public string? WorkerLane { get; set; }
    /// <summary>Filter by bucket type.</summary>
    public BucketType? BucketType { get; set; }
    /// <summary>Maximum number of results to return.</summary>
    public int? CountLimit { get; set; }
    /// <summary>Number of results to skip before returning.</summary>
    public int? Offset { get; set; }
    /// <summary>Filter by specific bucket IDs.</summary>
    public string[]? BucketIds { get; set; }
    /// <summary>Optional sort specification.</summary>
    public ApiSortByCriteria? SortBy { get; set; }

    internal MasterBucketQueryCriteria ToDomainCriteria()
    {
        return new MasterBucketQueryCriteria()
        {
            AgentConnectionId = AgentConnectionId,
            AgentWorkerId = AgentWorkerId,
            Priority = Priority?.ToRecord(),
            Status = Status?.ToRecord(),
            WorkerLane = WorkerLane,
            BucketType = BucketType?.ToRecord(),
            BucketIds = BucketIds ?? [],
        };
    }
}