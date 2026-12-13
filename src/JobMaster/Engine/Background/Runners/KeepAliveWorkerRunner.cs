using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Services.Master;

namespace JobMaster.Engine.Background.Runners;

/// <summary>
/// Sends a heartbeat for the current <c>AgentWorker</c> on every tick, keeping its
/// registration alive in the master store so other runners can detect it as active.
/// Runs every <see cref="SucceedInterval"/>.
/// </summary>
internal class KeepAliveWorkerRunner : EngineRunner, IKeepAliveWorkerRunner
{
    private IMasterHeartbeatService masterHeartbeatService;
    private readonly TimeSpan interval = TimeSpan.FromSeconds(5);
    
    protected override TimeSpan DefaultSucceedInterval => interval;

    public override bool IsKeepAlive => true;
    
    public KeepAliveWorkerRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker, useSemaphore: false)
    {
        masterHeartbeatService = backgroundAgentWorker.GetClusterAwareService<IMasterHeartbeatService>();
    }
    
    public override Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        try
        {
            masterHeartbeatService.Heartbeat(ResourceHeartbeatType.AgentWorker, BackgroundAgentWorker.AgentWorkerId);
            return Task.FromResult(OnTickResult.Success(this));
        }
        catch (Exception e)
        {
            return Task.FromResult(OnTickResult.Failed(this, e, "Heartbeat failed"));
        }
    }
}