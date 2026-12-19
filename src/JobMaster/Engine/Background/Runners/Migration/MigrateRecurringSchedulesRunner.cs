using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.Engine.Background.Runners.Migration;

/// <summary>
/// Continuously forwards <c>Active</c> recurring schedules on a <c>ClusterMode.Migrating</c> or
/// <c>ClusterMode.Archived</c> cluster to its <c>TargetActiveClusterId</c> cluster (on Archived: schedules
/// that landed after the switch; no target there is logged Critical). Recurring schedules have no "held" sub-status the way jobs
/// do — they're persisted <c>Active</c> immediately even under Migrating mode, but nothing ever plans
/// their next occurrences there (<c>ScheduleRecurringJobsRunner</c> only runs on <c>Active</c> clusters),
/// so every <c>Active</c> schedule on a Migrating cluster is a migration candidate. If the target
/// cluster isn't reachable, nothing is deleted here — schedules simply stay until the next tick.
/// </summary>
internal sealed class MigrateRecurringSchedulesRunner : JobMasterRunner, IMigrateRecurringSchedulesRunner
{
    private readonly IMasterClusterConfigurationService clusterConfigService;
    private readonly IMasterRecurringSchedulesService masterRecurringSchedulesService;
    private readonly IMasterRecurringSchedulesRepository schedulesRepo;

    public MigrateRecurringSchedulesRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        clusterConfigService = backgroundAgentWorker.GetClusterAwareService<IMasterClusterConfigurationService>();
        masterRecurringSchedulesService = backgroundAgentWorker.GetClusterAwareService<IMasterRecurringSchedulesService>();
        schedulesRepo = backgroundAgentWorker.GetClusterAwareRepository<IMasterRecurringSchedulesRepository>();
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (BackgroundAgentWorker.GracefulStopRequested)
            return OnTickResult.Skipped(this);

        var cfg = clusterConfigService.Get();
        if (cfg == null)
            return OnTickResult.Skipped(this);

        var startTimeUtc = DateTime.UtcNow;
        var criteria = new RecurringScheduleQueryCriteria
        {
            CountLimit = BackgroundAgentWorker.TransferBatchSize,
            Status = RecurringScheduleRecordStatus.Active,
        };

        var count = await masterRecurringSchedulesService.ProbeCountForAcquireAsync(criteria);
        if (count <= 0)
            return OnTickResult.Skipped(this);

        var isArchived = cfg.ClusterMode == ClusterConfigurationRecordMode.Archived;
        if (string.IsNullOrEmpty(cfg.TargetActiveClusterId))
        {
            if (isArchived)
            {
                Logger.Critical(
                    $"Archived cluster '{BackgroundAgentWorker.ClusterConnConfig.ClusterId}' holds {count} active recurring schedule(s) but has no cluster to move them to " +
                    "(it wasn't switched to Archived from Migrating). They will not run.",
                    JobMasterLogCategory.Cluster,
                    BackgroundAgentWorker.ClusterConnConfig.ClusterId);
            }

            return OnTickResult.Skipped(this);
        }

        var targetFactory = JobMasterClusterAwareComponentFactories.TryGetFactory(cfg.TargetActiveClusterId!);
        if (targetFactory == null)
        {
            var message =
                $"Target active cluster '{cfg.TargetActiveClusterId}' is not reachable from this process. " +
                "Recurring schedules remain on this cluster until this is resolved — nothing is lost.";
            if (isArchived)
                Logger.Critical(message, JobMasterLogCategory.Cluster, BackgroundAgentWorker.ClusterConnConfig.ClusterId);
            else
                Logger.Error(message, JobMasterLogCategory.Cluster, BackgroundAgentWorker.ClusterConnConfig.ClusterId);
            return OnTickResult.Skipped(this);
        }

        var schedules = await masterRecurringSchedulesService.AcquireAndFetchAsync(criteria, startTimeUtc.Add(JobMasterConstants.DurationToLockRecords));
        if (schedules.Count == 0)
            return OnTickResult.Skipped(this);

        var intakeService = targetFactory.GetService<IMasterRecurringScheduleIntakeService>();
        var maxBatchSize = OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(cfg.TargetActiveClusterId!);
        foreach (var partition in schedules.Partition(maxBatchSize))
        {
            await MigratePartitionAsync(intakeService, partition.ToList(), cfg.TargetActiveClusterId!);
        }

        return OnTickResult.Success(this);
    }

    private async Task MigratePartitionAsync(IMasterRecurringScheduleIntakeService intakeService, IList<RecurringScheduleRecord> schedules, string targetClusterId)
    {
        // Only delete what the target confirmed; the rest stays here and is retried once its lock expires.
        var confirmedIds = await intakeService.BulkInsertIfNotExistsAsync(schedules);
        var confirmedSet = new HashSet<Guid>(confirmedIds);
        var notConfirmed = schedules.Count(s => !confirmedSet.Contains(s.Id));
        if (notConfirmed > 0)
        {
            Logger.Error(
                $"{notConfirmed} recurring schedule(s) could not be confirmed on target cluster '{targetClusterId}'. " +
                "They were kept here and will be retried.",
                JobMasterLogCategory.Cluster,
                BackgroundAgentWorker.ClusterConnConfig.ClusterId);
        }

        if (confirmedIds.Count > 0)
        {
            await schedulesRepo.DeleteByIdsAsync(confirmedIds);
        }
    }

    // Archived clusters only get the odd late schedule; Migrating ones are draining real traffic.
    protected override TimeSpan DefaultSucceedInterval =>
        clusterConfigService.Get()?.ClusterMode == ClusterConfigurationRecordMode.Archived ? TimeSpan.FromMinutes(2.5) : TimeSpan.FromSeconds(30);
}
