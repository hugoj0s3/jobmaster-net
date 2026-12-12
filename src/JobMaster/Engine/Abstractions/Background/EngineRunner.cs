using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk;
using JobMaster.Sdk.Runners;

namespace JobMaster.Engine.Abstractions.Background;

/// <summary>Base class for the engine's runners: the SDK base plus the worker and the logger.</summary>
internal abstract class EngineRunner : JobMaster.Sdk.Runners.JobMasterRunner
{
    private readonly bool useSemaphore;

    protected readonly IEngineAgentWorker BackgroundAgentWorker;
    protected readonly IJobMasterLogger logger;

    protected EngineRunner(IEngineAgentWorker backgroundAgentWorker, bool useSemaphore = true)
    {
        BackgroundAgentWorker = backgroundAgentWorker;
        this.useSemaphore = useSemaphore;
        logger = backgroundAgentWorker.GetClusterAwareService<IJobMasterLogger>();
    }

    public override bool UsesSemaphore => useSemaphore;
}

/// <summary>Base class for the engine's bucket runners: the SDK base plus the worker and the logger.</summary>
internal abstract class EngineBucketRunner : BucketRunner, IJobMasterClusterAwareComponent
{
    protected readonly IEngineAgentWorker BackgroundAgentWorker;
    protected readonly IJobMasterLogger logger;

    protected EngineBucketRunner(IEngineAgentWorker backgroundAgentWorker)
    {
        BackgroundAgentWorker = backgroundAgentWorker;
        logger = backgroundAgentWorker.GetClusterAwareService<IJobMasterLogger>();
    }

    public JobMasterClusterConnectionConfig ClusterConnConfig => BackgroundAgentWorker.ClusterConnConfig;

    IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;
}
