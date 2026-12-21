namespace JobMaster.Api.Models;

/// <summary>Query criteria for listing hosts.</summary>
internal class ApiHostCriteria
{
    /// <summary>Maximum number of results to return.</summary>
    public int? CountLimit { get; set; }
    /// <summary>Number of results to skip before returning.</summary>
    public int? Offset { get; set; }
    /// <summary>Optional sort specification.</summary>
    public ApiSortByCriteria? SortBy { get; set; }
    /// <summary>Filter by alive status.</summary>
    public bool? IsAlive { get; set; }
}
