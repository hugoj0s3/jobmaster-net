using System.Text.Json;

namespace JobMaster.Api.Models;

/// <summary>
/// Body of <c>POST /{clusterId}/jobs</c>: a one-time job. Nothing falls back to the handler's or the cluster's values,
/// so every required value must be given. The cluster detail has the cluster's defaults, and the job definitions their
/// own.
/// </summary>
internal class ApiScheduleJobRequest
{
    /// <summary>Required. The job definition (handler) ID; any ID is accepted, no handler needs to exist yet.</summary>
    public string? JobDefinitionId { get; set; }

    /// <summary>Required. When the job runs, in UTC (a time without a zone is read as UTC). A past time runs it as soon as possible.</summary>
    public DateTime? ScheduledAt { get; set; }

    /// <summary>Required.</summary>
    public JobPriority? Priority { get; set; }

    /// <summary>Required. More than zero.</summary>
    public TimeSpan? Timeout { get; set; }

    /// <summary>Required. 0 or more.</summary>
    public int? MaxNumberOfRetries { get; set; }

    /// <summary>The worker lane; <c>null</c> for the default lane (workers without a lane).</summary>
    public string? WorkerLane { get; set; }

    /// <summary>A JSON object of the values the handler reads; <c>null</c> for none.</summary>
    public JsonElement? MsgData { get; set; }

    /// <summary>A JSON object of the job's metadata; <c>null</c> for none.</summary>
    public JsonElement? Metadata { get; set; }
}
