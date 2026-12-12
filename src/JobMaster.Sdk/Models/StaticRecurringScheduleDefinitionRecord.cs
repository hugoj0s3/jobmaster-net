namespace JobMaster.Sdk.Models;

/// <summary>
/// A static recurring schedule as declared in code: what <c>UpsertStatic</c> creates or updates on master.
/// Plain data; the recurrence expression and metadata are already in their stored form.
/// </summary>
public class StaticRecurringScheduleDefinitionRecord
{
    public string ClusterId { get; set; } = string.Empty;

    /// <summary>The schedule's id within its profile; stored as the schedule's static definition id.</summary>
    public string Id { get; set; } = string.Empty;

    public string JobDefinitionId { get; set; } = string.Empty;
    public string ExpressionTypeId { get; set; } = string.Empty;
    public string Expression { get; set; } = string.Empty;

    /// <summary><see langword="null"/> uses the handler's default.</summary>
    public JobRecordPriority? Priority { get; set; }

    /// <summary><see langword="null"/> uses the handler's default.</summary>
    public TimeSpan? Timeout { get; set; }

    /// <summary><see langword="null"/> uses the handler's default.</summary>
    public int? MaxNumberOfRetries { get; set; }

    public DateTime? StartAfter { get; set; }
    public DateTime? EndBefore { get; set; }

    /// <summary>Metadata as JSON (<see cref="Serialization.StorageJson"/> format).</summary>
    public string? Metadata { get; set; }

    public string? WorkerLane { get; set; }
}
