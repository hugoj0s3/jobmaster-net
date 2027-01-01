using System.Text.Json;

namespace JobMaster.Api.Models;

/// <summary>
/// Body of <c>POST /{clusterId}/recurring-schedules</c>: a dynamic recurring schedule. It's saved with exactly these
/// values. A <c>null</c> priority, timeout, retries or lane is saved as <c>null</c>: each run then takes the handler's
/// value, else the cluster's (or the default lane).
/// </summary>
internal class ApiScheduleRecurringRequest
{
    /// <summary>Required. The job definition (handler) ID; any ID is accepted, no handler needs to exist yet.</summary>
    public string? JobDefinitionId { get; set; }

    /// <summary>Required. The recurrence type, such as <c>NaturalCron</c>, <c>TimeSpanInterval</c> or <c>NCrontab</c>.</summary>
    public string? ExpressionTypeId { get; set; }

    /// <summary>Required. The recurrence, in the format of <see cref="ExpressionTypeId"/>.</summary>
    public string? Expression { get; set; }

    /// <summary><c>null</c>: the handler's at each run, else Medium.</summary>
    public JobPriority? Priority { get; set; }

    /// <summary>More than zero. <c>null</c>: the handler's at each run, else the cluster's.</summary>
    public TimeSpan? Timeout { get; set; }

    /// <summary>0 or more. <c>null</c>: the handler's at each run, else the cluster's.</summary>
    public int? MaxNumberOfRetries { get; set; }

    /// <summary><c>null</c>: the handler's lane at each run, else the default lane (workers without a lane).</summary>
    public string? WorkerLane { get; set; }

    /// <summary>In UTC (a time without a zone is read as UTC). Runs only after this time; <c>null</c> for from now.</summary>
    public DateTime? StartAfter { get; set; }

    /// <summary>In UTC (a time without a zone is read as UTC). Runs only before this time; <c>null</c> for no end.</summary>
    public DateTime? EndBefore { get; set; }

    /// <summary>A JSON object of the values each run's handler reads; <c>null</c> for none.</summary>
    public JsonElement? MsgData { get; set; }

    /// <summary>A JSON object of the schedule's metadata; <c>null</c> for none.</summary>
    public JsonElement? Metadata { get; set; }
}
