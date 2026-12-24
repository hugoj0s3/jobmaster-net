using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.Engine.Background.Runners.CleanUpData;

/// <summary>
/// Purges finalized jobs (Succeeded, Failed, Cancelled, Aborted) from the master repository
/// once they are older than the cluster's <c>DataRetentionTtl</c>.
/// Skipped when no TTL is configured. A distributed lock prevents concurrent purges across
/// coordinator workers. A <see cref="ConsecutiveBurstLimiter"/> shortens the next interval
/// when a full batch was deleted, allowing the runner to drain large backlogs quickly before
/// returning to its normal <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal sealed class DeleteOldFinalJobsRunner : JobMasterRunner, IDeleteOldFinalJobsRunner
{
    private readonly IMasterClusterConfigurationService clusterConfigService;
    private readonly IMasterJobsRepository jobsRepo;
    private readonly IMasterLogsRepository logsRepo;
    private readonly IMasterDistributedLockerService locker;
    private readonly JobMasterLockKeys lockKeys;
    private readonly ConsecutiveBurstLimiter burstLimiter;

    public DeleteOldFinalJobsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        clusterConfigService = backgroundAgentWorker.GetClusterAwareService<IMasterClusterConfigurationService>();
        jobsRepo = backgroundAgentWorker.GetClusterAwareRepository<IMasterJobsRepository>();
        logsRepo = backgroundAgentWorker.GetClusterAwareRepository<IMasterLogsRepository>();
        locker = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        lockKeys = JobMasterLockKeys.For(backgroundAgentWorker.ClusterConnConfig.ClusterId);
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
                $"Archive cluster '{archiveClusterId}' is not configured in this app. Finished jobs are kept here, " +
                "not archived or deleted, until a worker runs in an app that configures it.",
                JobMasterLogCategory.Cluster,
                BackgroundAgentWorker.ClusterConnConfig.ClusterId);
            return OnTickResult.Skipped(SucceedInterval);
        }

        var cutoff = DateTime.UtcNow - cfg.DataRetentionTtl;

        var desiredNext = SucceedInterval;
        var burstNext = TimeSpan.FromMinutes(1);
        var lockDuration = burstNext + TimeSpan.FromMinutes(1);

        var lockToken = locker.TryLock(lockKeys.JobsCleanupLock(), lockDuration);
        if (lockToken == null)
        {
            return OnTickResult.Locked(TimeSpan.FromMinutes(2));
        }

        try
        {
            var purgeCount = 0;
            if (archiveFactory != null)
            {
                var archiveService = archiveFactory.GetService<IMasterJobIntakeService>();
                var candidates = await jobsRepo.QueryFinalizedToPurgeAsync(cutoff, BackgroundAgentWorker.TransferBatchSize);
                var maxBatchSize = OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(archiveClusterId!);
                foreach (var partition in candidates.Partition(maxBatchSize))
                {
                    purgeCount += await ArchivePartitionAsync(archiveService, partition.ToList(), archiveClusterId!);
                }
            }
            else
            {
                var purgedIds = await jobsRepo.PurgeFinalizedAsync(cutoff, BackgroundAgentWorker.TransferBatchSize);

                // JobExecution-category logs of a purged job are removed here (archive path: in
                // ArchivePartitionAsync) — DeleteOldLogsRunner deliberately excludes this category from its own
                // blanket purge, so this is the only place these logs are ever removed. Without an archive
                // target they're simply lost, same as the job/execution rows already are in that case.
                var maxBatchSize = OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(BackgroundAgentWorker.ClusterConnConfig.ClusterId);
                foreach (var partition in purgedIds.Partition(maxBatchSize))
                {
                    var idStrings = partition.Select(id => id.ToString("N")).ToList();
                    var logsToDelete = await logsRepo.QueryForReferenceIdsAsync(JobMasterLogCategory.JobExecution, idStrings);
                    if (logsToDelete.Count > 0)
                    {
                        await logsRepo.DeleteByIdsAsync(logsToDelete.Select(l => l.Id).ToList());
                    }
                }
                
                purgeCount = purgedIds.Count;
            }

            var next = burstLimiter.Next(desiredNext, burstNext, purgeCount);
            return OnTickResult.Success(next);
        }
        finally
        {
            locker.ReleaseLock(lockKeys.JobsCleanupLock(), lockToken);
        }
    }

    private async Task<int> ArchivePartitionAsync(IMasterJobIntakeService archiveService, IList<JobRecord> candidates, string archiveClusterId)
    {
        var candidateIds = candidates.Select(j => j.Id).ToList();
        var executions = await jobsRepo.QueryJobExecutionsForJobsAsync(candidateIds);
        // "N" format (no dashes) -- matches how JobMasterLoggerExtensions stores ReferenceId
        // for every JobExecution-category log (referenceId.ToString("N")).
        var jobLogs = await logsRepo.QueryForReferenceIdsAsync(
            JobMasterLogCategory.JobExecution, candidateIds.Select(id => id.ToString("N")).ToList());

        // Only delete what the archive confirmed; the rest stays here and is retried next tick.
        var confirmedIds = await archiveService.BulkInsertIfNotExistsAsync(candidates, executions, jobLogs);
        var confirmedSet = new HashSet<Guid>(confirmedIds);
        var notConfirmed = candidateIds.Count(id => !confirmedSet.Contains(id));
        if (notConfirmed > 0)
        {
            Logger.Error(
                $"{notConfirmed} finalized job(s) could not be confirmed on archive cluster '{archiveClusterId}'. " +
                "They were kept here and will be retried.",
                JobMasterLogCategory.Cluster,
                BackgroundAgentWorker.ClusterConnConfig.ClusterId);
        }

        if (confirmedIds.Count > 0)
        {
            await jobsRepo.DeleteByIdsAsync(confirmedIds);
        }

        // Logs already loaded above: delete those of the confirmed jobs (same as MigrateJobsRunner).
        var confirmedIdStrings = new HashSet<string>(confirmedIds.Select(id => id.ToString("N")));
        var confirmedJobLogs = jobLogs.Where(l => l.ReferenceId != null && confirmedIdStrings.Contains(l.ReferenceId)).ToList();
        if (confirmedJobLogs.Count > 0)
        {
            await logsRepo.DeleteByIdsAsync(confirmedJobLogs.Select(l => l.Id).ToList());
        }

        return confirmedIds.Count;
    }

    protected override TimeSpan DefaultSucceedInterval => RunnerDelayUtil.CalcCleanUpDelay(clusterConfigService.Get()?.DataRetentionTtl);
}
