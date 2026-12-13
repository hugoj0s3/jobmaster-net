using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Background.Runners.JobsExecution;

internal sealed class StandardBucketJobsOnboardingSource : IJobsOnboardingSource
{
    private readonly IAgentJobsDispatcherService dispatcher;
    private readonly AgentConnectionIdRecord agentConnectionId;
    private readonly string bucketId;

    public StandardBucketJobsOnboardingSource(
        IAgentJobsDispatcherService dispatcher,
        AgentConnectionIdRecord agentConnectionId,
        string bucketId)
    {
        this.dispatcher = dispatcher;
        this.agentConnectionId = agentConnectionId;
        this.bucketId = bucketId;
    }

    public Task<IList<JobRecord>> PullAsync(int count, DateTime? scheduledAt)
        => dispatcher.PullForProcessingAsync(agentConnectionId, bucketId, count, scheduledAt);
}
