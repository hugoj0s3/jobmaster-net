using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;

namespace JobMaster.Engine.Abstractions.Models.Jobs;

/// <summary>Engine-side creation and state rules for <see cref="JobExecutionRecord"/>.</summary>
internal static class JobExecutionRecords
{
    public static JobExecutionRecord New(string clusterId) => new()
    {
        ClusterId = clusterId,
        Id = JobMasterRandomUtil.NewGuid7(),
        StartedAt = DateTime.UtcNow,
    };

    public static AgentConnectionId? GetAgentConnectionId(this JobExecutionRecord execution)
        => string.IsNullOrEmpty(execution.AgentConnectionId) ? null : new AgentConnectionId(execution.AgentConnectionId!);

    public static HostId? GetHostId(this JobExecutionRecord execution)
        => string.IsNullOrEmpty(execution.HostId) ? null : HostId.Recover(execution.HostDisplayName ?? string.Empty, execution.HostId!);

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
}
