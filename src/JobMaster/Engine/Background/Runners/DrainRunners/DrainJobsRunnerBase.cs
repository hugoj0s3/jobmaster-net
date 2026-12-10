using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Background.Runners;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;

namespace JobMaster.Engine.Background.Runners.DrainRunners;

internal abstract class DrainJobsRunnerBase : BucketAwareRunner, IDrainJobsRunner
{
    protected IMasterBucketsService masterBucketsService;
    protected IAgentJobsDispatcherService agentJobsDispatcherService;
    protected DrainJobsRunnerBase(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        agentJobsDispatcherService = backgroundAgentWorker.GetClusterAwareService<IAgentJobsDispatcherService>();
    }

    public void DefineBucketId(string bucketId)
    {
        BucketId = bucketId;
    }
}