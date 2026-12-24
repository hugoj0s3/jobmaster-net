using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk.Cancellation;

namespace JobMaster.Engine.Background.Runners;

/// <summary>
/// Monitors distributed lock signals to coordinate a worker's two stops (terms in
/// <see cref="JobMasterStopControlFactory"/>). Detects an immediate-stop lock and calls <c>StopImmediatelyAsync</c>,
/// or a graceful-stop lock and calls <c>RequestGracefulStop</c>. Once a graceful stop's period has elapsed, forces an
/// immediate stop. Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class WorkerStopCoordinatorRunner : JobMasterRunner, IWorkerStopCoordinatorRunner
{
    private readonly JobMasterLockKeys lockKeys;
    private readonly IMasterDistributedLockerService masterDistributedLockerService;

    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromSeconds(30);

    public WorkerStopCoordinatorRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        lockKeys = JobMasterLockKeys.For(backgroundAgentWorker.ClusterConnConfig.ClusterId);
        masterDistributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
    }
    
    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (masterDistributedLockerService.IsLocked(lockKeys.WorkerImmediateStopLock(BackgroundAgentWorker.AgentWorkerId)) && !BackgroundAgentWorker.StopImmediatelyRequested)
        {
            await BackgroundAgentWorker.StopImmediatelyAsync();
            return OnTickResult.Success(TimeSpan.Zero); // Stop immediately
        }

        if (masterDistributedLockerService.IsLocked(lockKeys.WorkerGracefulStopLock(BackgroundAgentWorker.AgentWorkerId)) && !BackgroundAgentWorker.GracefulStopRequested)
        {
            BackgroundAgentWorker.RequestGracefulStop();
            return OnTickResult.Success(TimeSpan.Zero);
        }
        
        if (BackgroundAgentWorker.StopImmediatelyRequested)
        {
            return OnTickResult.Failed(this);
        }
        
        // Only run if stop has been requested
        if (!BackgroundAgentWorker.GracefulStopRequested)
        {
            return OnTickResult.Success(this);
        }
        
        // Check if enough time has passed since stop was requested
        var stopDeadline = BackgroundAgentWorker.GracefulStopRequestedAt!.Value.Add(BackgroundAgentWorker.GracefulStopPeriod!.Value);
        if (DateTime.UtcNow < stopDeadline)
        {
            return OnTickResult.Success(TimeSpan.FromSeconds(30));
        }
        
        // After friendly stop deadline, stop immediately.
        await BackgroundAgentWorker.StopImmediatelyAsync();
        return OnTickResult.Success(TimeSpan.FromSeconds(10));
    }

}
