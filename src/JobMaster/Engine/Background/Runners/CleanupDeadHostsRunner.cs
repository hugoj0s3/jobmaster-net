using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk;

namespace JobMaster.Engine.Background.Runners;

/// <summary>
/// Removes host records that have not sent a heartbeat within the dead-host threshold.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class CleanupDeadHostsRunner : JobMasterRunner, ICleanupDeadHostsRunner
{
    private static readonly TimeSpan DeleteHostThreshold = TimeSpan.FromMinutes(5);
    
    private readonly IMasterHostService masterHostService;

    public CleanupDeadHostsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        masterHostService = backgroundAgentWorker.GetClusterAwareService<IMasterHostService>();
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        try
        {
            var allHosts = await masterHostService.QueryAllAsync();
            var deadHosts = allHosts.Where(h => h.LastHeartbeat < DateTime.UtcNow - DeleteHostThreshold).ToList();
            
            if (deadHosts.Any())
            {
                var deadHostIds = deadHosts.Select(h => h.Id).ToList();
                await masterHostService.DeleteHostsAsync(deadHostIds);
                
                Logger.Info($"Deleted {deadHosts.Count} dead hosts: {string.Join(", ", deadHostIds)}");
            }
            
            return OnTickResult.Success(this);
        }
        catch (Exception e)
        {
            return OnTickResult.Failed(this, e, "Failed to cleanup dead hosts");
        }
    }
    
    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromMinutes(5);

    public override bool UsesSemaphore => false;
}
