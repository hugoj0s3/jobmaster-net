using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Services.Master;

namespace JobMaster.Engine.Background.Runners;

/// <summary>
/// Sends a heartbeat for the current <c>Host</c> and calls <c>UpdateStatsAsync</c> on
/// every tick, keeping the host registration alive and its runtime statistics up to date.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class KeepAliveHostRunner : JobMasterRunner, IKeepAliveHostRunner
{
    private readonly IMasterHeartbeatService masterHeartbeatService;
    private readonly IMasterHostService masterHostService;

    public KeepAliveHostRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        masterHeartbeatService = backgroundAgentWorker.GetClusterAwareService<IMasterHeartbeatService>();
        masterHostService = backgroundAgentWorker.GetClusterAwareService<IMasterHostService>();
    }

    public override Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        try
        {
            masterHeartbeatService.Heartbeat(ResourceHeartbeatType.Host, this.BackgroundAgentWorker.HostId);
            masterHostService.UpdateStatsAsync(this.BackgroundAgentWorker.HostId);
            
            return Task.FromResult(OnTickResult.Success(this));
        }
        catch (Exception e)
        {
            return Task.FromResult(OnTickResult.Failed(this, e, "Heartbeat failed"));
        }
    }
    
    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromSeconds(5);

    public override bool IsKeepAlive => true;

    public override bool UsesSemaphore => false;
}