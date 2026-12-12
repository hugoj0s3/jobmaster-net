using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services.Master;

namespace JobMaster.Engine.Background.Runners.JobAndRecurringScheduleLifeCycleControl;

/// <summary>
/// Keeps in-process static recurring schedule definitions alive by refreshing their
/// <c>LastEnsured</c> timestamp in bulk on every tick. Also inactivates any static
/// definitions cluster-wide that have not been refreshed for over one hour, indicating
/// the owning process is no longer running them. A distributed lock prevents concurrent
/// execution across coordinator workers.
/// Runs every <see cref="SucceedInterval"/>.
/// </summary>
internal class StaticRecurringDefinitionsKeepAliveRunner : JobMasterRunner
{
    private readonly IMasterRecurringSchedulesService masterRecurringSchedulesService;
    private readonly IMasterDistributedLockerService masterDistributedLockerService;
    private readonly JobMasterLockKeys lockKeys;

    public override TimeSpan SucceedInterval => TimeSpan.FromMinutes(1);

    public StaticRecurringDefinitionsKeepAliveRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker, bucketAwareLifeCycle: false, useSemaphore: true)
    {
        masterRecurringSchedulesService = backgroundAgentWorker.GetClusterAwareService<IMasterRecurringSchedulesService>();
        masterDistributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        lockKeys = new JobMasterLockKeys(this.BackgroundAgentWorker.ClusterConnConfig.ClusterId);
    }

    public override Task OnStartAsync(CancellationToken ct)
    {
        return Task.CompletedTask;
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        var lockDuration = TimeSpan.FromMinutes(2.5);
        var lockKey = lockKeys.StaticDefinitionsKeepAliveLock();
        var lockToken = masterDistributedLockerService.TryLock(lockKey, lockDuration);
        if (lockToken == null)
        {
            return OnTickResult.Locked(TimeSpan.FromSeconds(10));
        }

        try
        {
            var clusterId = BackgroundAgentWorker.ClusterConnConfig.ClusterId;
            var ids = StaticRecurringDefinitionIdsKeeper.GetAll(clusterId);
            if (ids.Count > 0)
            {
                masterRecurringSchedulesService.BulkUpdateStaticDefinitionLastEnsured(ids.ToList(), DateTime.UtcNow);
            }

            var cutoff = DateTime.UtcNow - TimeSpan.FromHours(1);
            await masterRecurringSchedulesService.InactivateStaticDefinitionsOlderThanAsync(cutoff);

            return OnTickResult.Success(this);
        }
        catch (Exception)
        {
            return OnTickResult.Failed(this);
        }
        finally
        {
            masterDistributedLockerService.ReleaseLock(lockKey, lockToken);
        }
    }
}
