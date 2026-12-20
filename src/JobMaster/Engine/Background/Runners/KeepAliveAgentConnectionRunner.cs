using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Services.Master;

namespace JobMaster.Engine.Background.Runners;

/// <summary>
/// Sends a heartbeat for the current <c>AgentConnection</c> on every tick, keeping its
/// registration alive in the master store so other runners can detect it as active.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class KeepAliveAgentConnectionRunner : AgentConnectionAwareRunner, IKeepAliveAgentConnectionRunner
{
    private readonly IMasterHeartbeatService masterHeartbeatService;

    public KeepAliveAgentConnectionRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        masterHeartbeatService = backgroundAgentWorker.GetClusterAwareService<IMasterHeartbeatService>();
    }

    public override Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        try
        {
            masterHeartbeatService.Heartbeat(
                ResourceHeartbeatType.AgentConnection,
                this.AgentConnectionId.IdValue);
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