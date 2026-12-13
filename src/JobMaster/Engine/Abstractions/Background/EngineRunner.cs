using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk;
using JobMaster.Sdk.Runners;

namespace JobMaster.Engine.Abstractions.Background;

/// <summary>Base class for the engine's runners: the SDK base plus the worker and the logger.</summary>
internal abstract class EngineRunner : JobMaster.Sdk.Runners.JobMasterRunner
{
    private readonly bool useSemaphore;

    protected readonly IJobMasterBackgroundAgentWorker BackgroundAgentWorker;
    protected readonly IJobMasterLogger logger;

    protected EngineRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker, bool useSemaphore = true)
    {
        BackgroundAgentWorker = backgroundAgentWorker;
        this.useSemaphore = useSemaphore;
        logger = backgroundAgentWorker.GetClusterAwareService<IJobMasterLogger>();
    }

    public override bool UsesSemaphore => useSemaphore;
}
