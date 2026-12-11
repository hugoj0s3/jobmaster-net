namespace JobMaster.Sdk.Models;

/// <summary>One execution attempt of a job, as a storage provider persists it.</summary>
public class JobExecutionRecord
{
    public string ClusterId { get; set; } = string.Empty;
    public Guid Id { get; set; }
    public Guid JobId { get; set; }
    public DateTime StartedAt { get; set; }
    public string? AgentConnectionId { get; set; }
    public string? AgentWorkerId { get; set; }
    public string? BucketId { get; set; }
    public string? HostId { get; set; }
    public string? HostDisplayName { get; set; }
    public DateTime? FinalizedAt { get; set; }
    public string? OutcomeMessage { get; set; }
    public JobExecutionOutcome Outcome { get; set; }
}

/// <summary>
/// Final outcome of one execution attempt. Values start at <c>1</c>; <c>0</c> means not finalized yet.
/// </summary>
public enum JobExecutionOutcome
{
    /// <summary>The handler ran to completion without throwing an exception.</summary>
    Succeeded = 1,
    /// <summary>The handler did not complete successfully (exception, timeout or cancellation).</summary>
    Failed,
}
