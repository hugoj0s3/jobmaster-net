using JobMaster.Sdk.Utils;

namespace JobMaster.Sdk.Models;

/// <summary>Creation and state rules for a <see cref="JobExecutionRecord"/>.</summary>
public static class SdkJobExecutionRecords
{
    public static JobExecutionRecord New(string clusterId) => new()
    {
        ClusterId = clusterId,
        Id = JobMasterRandomUtil.NewGuid7(),
        StartedAt = DateTime.UtcNow,
    };

    public static void Fail(this JobExecutionRecord execution, string message)
    {
        execution.Outcome = JobExecutionOutcome.Failed;
        execution.FinalizedAt = DateTime.UtcNow;
        execution.OutcomeMessage = message;
    }

    public static void Succeed(this JobExecutionRecord execution)
    {
        execution.FinalizedAt = DateTime.UtcNow;
        execution.Outcome = JobExecutionOutcome.Succeeded;
        execution.OutcomeMessage = "Job execution completed successfully.";
    }

    public static void ReassignToCluster(this JobExecutionRecord execution, string clusterId) => execution.ClusterId = clusterId;

    /// <summary>
    /// Throws if <see cref="Succeed"/> or <see cref="Fail"/> was never called.
    /// Called by the service layer before persisting the record.
    /// </summary>
    public static void EnsureFinalized(this JobExecutionRecord execution)
    {
        if ((int)execution.Outcome == 0)
            throw new InvalidOperationException($"JobExecution {execution.Id.ToBase64()} has no outcome set. Call Succeed() or Fail() before persisting.");
    }

    public static AgentConnectionIdRecord? GetAgentConnectionId(this JobExecutionRecord execution)
        => string.IsNullOrEmpty(execution.AgentConnectionId) ? null : new AgentConnectionIdRecord(execution.AgentConnectionId!);

    public static HostIdRecord? GetHostId(this JobExecutionRecord execution)
        => string.IsNullOrEmpty(execution.HostId) ? null : HostIdRecord.Recover(execution.HostDisplayName ?? string.Empty, execution.HostId!);
}
