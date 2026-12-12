using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Config;

namespace JobMaster.Engine.Abstractions.Background;

internal abstract class BucketAwareRunner : JobMasterRunner, IBucketAwareRunner
{
    public string? BucketId { get; set; }
    protected BucketAwareRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : 
        base(backgroundAgentWorker, true, false)
    {
    }
    
    public override async Task OnStopAsync()
    {
        if (!string.IsNullOrEmpty(BucketId))
        {
            await BackgroundAgentWorker.WorkerClusterOperations.MarkBucketAsLostIfNotDrainingAsync(BucketId!);
        }
        
        await base.OnStopAsync();
    }

    public JobMasterClusterConnectionConfig ClusterConnConfig => this.BackgroundAgentWorker.ClusterConnConfig;

    IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;
}