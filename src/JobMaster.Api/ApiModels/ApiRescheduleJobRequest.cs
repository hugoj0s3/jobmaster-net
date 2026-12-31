namespace JobMaster.Api.Models;

/// <summary>Body of <c>POST /{clusterId}/jobs/{id}/reschedule</c>.</summary>
internal class ApiRescheduleJobRequest
{
    /// <summary>
    /// New execution time, in UTC (a time without a zone is read as UTC). At least 5 seconds after the job's previous
    /// scheduled time; a time in the past runs it as soon as possible.
    /// </summary>
    public DateTime? ScheduledAt { get; set; }
}
