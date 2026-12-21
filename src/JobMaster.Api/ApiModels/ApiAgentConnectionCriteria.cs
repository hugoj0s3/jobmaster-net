namespace JobMaster.Api.Models;

/// <summary>Query criteria for listing agent connections.</summary>
internal class ApiAgentConnectionCriteria
{
    /// <summary>Maximum number of results to return.</summary>
    public int? CountLimit { get; set; }
    /// <summary>Number of results to skip before returning.</summary>
    public int? Offset { get; set; }
    /// <summary>Optional sort specification.</summary>
    public ApiSortByCriteria? SortBy { get; set; }
}
