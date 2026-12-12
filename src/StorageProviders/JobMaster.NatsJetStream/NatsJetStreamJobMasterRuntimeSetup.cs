using JobMaster.Sdk;
using JobMaster.Sdk.Utils;

namespace JobMaster.NatsJetStream;

internal class NatsJetStreamJobMasterRuntimeSetup : IProviderRuntimeSetup
{
    public Task<IList<string>> ValidateAsync(IProviderRuntimeContext context)
    {
        // Only restrict TransientThreshold when NATS JetStream plays the Execution role
        // (standalone NATS connection or hybrid connection with NATS on Execution).
        // When NATS is used only for Transport, jobs scheduled beyond 5 minutes are held on
        // the master and dispatched to the non-NATS Execution provider later.
        var errors = new List<string>();

        foreach (var cluster in context.Clusters)
        {
            var natsRunsJobs = cluster.GetAgentConnectionConfigs()
                .Any(a => a.ExecutionConfig.RepoType == NatsJetStreamConstants.RepoType);

            if (natsRunsJobs && cluster.TransientThreshold > NatsJetStreamConstants.MaxThreshold)
            {
                var docUrl = JobMasterDocUrls.Page(NatsJetStreamConstants.DocsPage, "transientthreshold-and-nats-capacity");
                errors.Add(
                    $"Cluster {cluster.Config.ClusterId}: TransientThreshold ({cluster.TransientThreshold}) must be less than or equal to {NatsJetStreamConstants.MaxThreshold} when using NatsJetStream. See {docUrl}");
            }
        }

        return Task.FromResult<IList<string>>(errors);
    }

    public Task OnBeforeStartAsync(IProviderRuntimeContext context) => Task.CompletedTask;
}
