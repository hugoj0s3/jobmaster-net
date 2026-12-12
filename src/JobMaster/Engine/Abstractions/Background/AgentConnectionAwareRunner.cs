using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Sdk.Runners;

namespace JobMaster.Engine.Abstractions.Background;

/// <summary>
/// Base for runners that need the worker's own <see cref="AgentConnectionId"/> but aren't scoped to a
/// single bucket (unlike <see cref="EngineBucketRunner"/>, which resolves its connection from the bucket
/// it's assigned to). Only for workers that have an agent connection: every mode but Coordinator.
/// </summary>
internal abstract class AgentConnectionAwareRunner : EngineRunner
{
    public AgentConnectionId AgentConnectionId { get; }

    protected AgentConnectionAwareRunner(
        IEngineAgentWorker backgroundAgentWorker,
        bool useSemaphore = true)
        : base(backgroundAgentWorker, useSemaphore)
    {
        var agentConnectionId = backgroundAgentWorker.AgentConnectionId
            ?? throw new InvalidOperationException($"{GetType().Name} needs an agent connection, but worker {backgroundAgentWorker.AgentWorkerId} has none.");
        AgentConnectionId = new AgentConnectionId(agentConnectionId);
    }
}
