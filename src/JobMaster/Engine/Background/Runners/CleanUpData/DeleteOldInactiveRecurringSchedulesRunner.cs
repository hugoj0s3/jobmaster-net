using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.Engine.Background.Runners.CleanUpData;

/// <summary>
/// Purges terminated recurring schedules from the master repository once they are older
/// than the cluster's <c>DataRetentionTtl</c> (only schedules with a non-null
/// <c>TerminatedAt</c> are eligible).
/// Skipped when no TTL is configured. A distributed lock prevents concurrent purges across
/// coordinator workers. A <see cref="ConsecutiveBurstLimiter"/> shortens the next interval
/// when a full batch was deleted, allowing the runner to drain large backlogs quickly before
/// returning to its normal <see cref="JobMasterRunner.SucceedInterval"/>
/// </summary>
internal sealed class DeleteOldInactiveRecurringSchedulesRunner : JobMasterRunner, IDeleteOldInactiveRecurringSchedulesRunner
{
    private readonly IMasterClusterConfigurationService clusterConfigService;
    private readonly IMasterRecurringSchedulesRepository schedulesRepo;
    private readonly IMasterDistributedLockerService locker;
    private readonly JobMasterLockKeys lockKeys;
    private readonly ConsecutiveBurstLimiter burstLimiter;

    public DeleteOldInactiveRecurringSchedulesRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        clusterConfigService = backgroundAgentWorker.GetClusterAwareService<IMasterClusterConfigurationService>();
        schedulesRepo = backgroundAgentWorker.GetClusterAwareRepository<IMasterRecurringSchedulesRepository>();
        locker = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        lockKeys = new JobMasterLockKeys(backgroundAgentWorker.ClusterConnConfig.ClusterId);
        burstLimiter = new ConsecutiveBurstLimiter(10, BackgroundAgentWorker.TransferBatchSize);
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (BackgroundAgentWorker.GracefulStopRequested)
            return OnTickResult.Skipped(this);

        var cfg = clusterConfigService.Get();
        if (cfg == null || cfg.DataRetentionTtl <= TimeSpan.Zero)
            return OnTickResult.Skipped(SucceedInterval);

        var archiveClusterId = cfg.TargetArchivedClusterId;
        var archiveFactory = string.IsNullOrEmpty(archiveClusterId)
            ? null
            : JobMasterClusterAwareComponentFactories.TryGetFactory(archiveClusterId!);

        // Startup validates the target set in this app's code, but the saved one also applies to an app that doesn't
        // set it. Checked before the lock, so a worker that can reach the archive isn't held up by this one.
        if (!string.IsNullOrEmpty(archiveClusterId) && archiveFactory == null)
        {
            Logger.Error(
                $"Archive cluster '{archiveClusterId}' is not configured in this app. Ended recurring schedules are kept here, " +
                "not archived or deleted, until a worker runs in an app that configures it.",
                JobMasterLogCategory.Cluster,
                BackgroundAgentWorker.ClusterConnConfig.ClusterId);
            return OnTickResult.Skipped(SucceedInterval);
        }

        var cutoff = DateTime.UtcNow - cfg.DataRetentionTtl;

        var desiredNext = SucceedInterval;
        var burstNext = TimeSpan.FromMinutes(1);
        var lockDuration = burstNext + TimeSpan.FromMinutes(1);

        var lockToken = locker.TryLock(lockKeys.RecurringSchedulesCleanupLock(), lockDuration);
        if (lockToken == null)
        {
            return OnTickResult.Locked(TimeSpan.FromMinutes(2));
        }

        try
        {
            var deleted = 0;
            if (archiveFactory != null)
            {
                var archiveService = archiveFactory.GetService<IMasterRecurringScheduleIntakeService>();
                var candidates = await schedulesRepo.QueryTerminatedToPurgeAsync(cutoff, BackgroundAgentWorker.TransferBatchSize);
                var maxBatchSize = OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(archiveClusterId!);
                foreach (var partition in candidates.Partition(maxBatchSize))
                {
                    deleted += await ArchivePartitionAsync(archiveService, partition.ToList(), archiveClusterId!);
                }
            }
            else
            {
                deleted = await schedulesRepo.PurgeTerminatedAsync(cutoff, BackgroundAgentWorker.TransferBatchSize);
            }

            var next = burstLimiter.Next(desiredNext, burstNext, deleted);
            return OnTickResult.Success(next);
        }
        finally
        {
            locker.ReleaseLock(lockKeys.RecurringSchedulesCleanupLock(), lockToken);
        }
    }

    private async Task<int> ArchivePartitionAsync(IMasterRecurringScheduleIntakeService archiveService, IList<RecurringScheduleRecord> candidates, string archiveClusterId)
    {
        // Only delete what the archive confirmed; the rest stays here and is retried next tick.
        var confirmedIds = await archiveService.BulkInsertIfNotExistsAsync(candidates);
        var confirmedSet = new HashSet<Guid>(confirmedIds);
        var notConfirmed = candidates.Count(s => !confirmedSet.Contains(s.Id));
        if (notConfirmed > 0)
        {
            Logger.Error(
                $"{notConfirmed} terminated recurring schedule(s) could not be confirmed on archive cluster '{archiveClusterId}'. " +
                "They were kept here and will be retried.",
                JobMasterLogCategory.Cluster,
                BackgroundAgentWorker.ClusterConnConfig.ClusterId);
        }

        return confirmedIds.Count > 0 ? await schedulesRepo.DeleteByIdsAsync(confirmedIds) : 0;
    }

    protected override TimeSpan DefaultSucceedInterval => RunnerDelayUtil.CalcCleanUpDelay(clusterConfigService.Get()?.DataRetentionTtl);
}
