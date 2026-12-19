using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.Engine.Background.Runners.Migration;

/// <summary>
/// Continuously forwards <c>OnMaster</c> (held) jobs on a <c>ClusterMode.Migrating</c> or
/// <c>ClusterMode.Archived</c> cluster to its <c>TargetActiveClusterId</c> cluster (on Archived: jobs that
/// landed after the switch; no target there is logged Critical). Nothing else ever advances an
/// <c>OnMaster</c> job on these clusters (<see cref="JobAndRecurringScheduleLifeCycleControl.AssignJobsToBucketsRunner"/>
/// only runs on <c>Active</c> clusters), so this runner has the field to itself. Uses the same
/// partition-lock acquire primitive as <c>AssignJobsToBucketsRunner</c>, so concurrent Coordinators on
/// the same cluster naturally split the work. If the target cluster isn't reachable, nothing is
/// deleted here — jobs simply stay held until the next tick, since (unlike purging) there's no TTL
/// forcing a decision.
/// </summary>
internal sealed class MigrateJobsRunner : JobMasterRunner, IMigrateJobsRunner
{
    private readonly IMasterClusterConfigurationService clusterConfigService;
    private readonly IMasterJobsService masterJobsService;
    private readonly IMasterJobsRepository jobsRepo;
    private readonly IMasterLogsRepository logsRepo;

    public MigrateJobsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        clusterConfigService = backgroundAgentWorker.GetClusterAwareService<IMasterClusterConfigurationService>();
        masterJobsService = backgroundAgentWorker.GetClusterAwareService<IMasterJobsService>();
        jobsRepo = backgroundAgentWorker.GetClusterAwareRepository<IMasterJobsRepository>();
        logsRepo = backgroundAgentWorker.GetClusterAwareRepository<IMasterLogsRepository>();
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (BackgroundAgentWorker.GracefulStopRequested)
            return OnTickResult.Skipped(this);

        var cfg = clusterConfigService.Get();
        if (cfg == null)
            return OnTickResult.Skipped(this);

        var startTimeUtc = DateTime.UtcNow;
        var criteria = new JobQueryCriteria
        {
            CountLimit = BackgroundAgentWorker.TransferBatchSize,
            Status = JobRecordStatus.OnMaster,
            SortBy = new SortByCriteria { Property = nameof(JobRecord.NextPlanExecutionAt), Ascending = true },
        };

        var probe = await masterJobsService.ProbeForAcquireAsync(criteria);
        if (probe.Count <= 0)
            return OnTickResult.Skipped(this);

        var isArchived = cfg.ClusterMode == ClusterConfigurationRecordMode.Archived;
        if (string.IsNullOrEmpty(cfg.TargetActiveClusterId))
        {
            if (isArchived)
            {
                Logger.Critical(
                    $"Archived cluster '{BackgroundAgentWorker.ClusterConnConfig.ClusterId}' holds {probe.Count} job(s) but has no cluster to move them to " +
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
                "Held jobs remain on master until this is resolved — nothing is lost.";
            if (isArchived)
                Logger.Critical(message, JobMasterLogCategory.Cluster, BackgroundAgentWorker.ClusterConnConfig.ClusterId);
            else
                Logger.Error(message, JobMasterLogCategory.Cluster, BackgroundAgentWorker.ClusterConnConfig.ClusterId);
            return OnTickResult.Skipped(this);
        }

        var jobs = await masterJobsService.AcquireAndFetchAsync(criteria, startTimeUtc.Add(JobMasterConstants.DurationToLockRecords));
        if (jobs.Count == 0)
            return OnTickResult.Skipped(this);

        var intakeService = targetFactory.GetService<IMasterJobIntakeService>();
        var maxBatchSize = OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(cfg.TargetActiveClusterId!);
        foreach (var partition in jobs.Partition(maxBatchSize))
        {
            await MigratePartitionAsync(intakeService, partition.ToList(), cfg.TargetActiveClusterId!);
        }

        return OnTickResult.Success(this);
    }

    private async Task MigratePartitionAsync(IMasterJobIntakeService intakeService, IList<JobRecord> jobs, string targetClusterId)
    {
        var jobIds = jobs.Select(j => j.Id).ToList();
        var executions = await jobsRepo.QueryJobExecutionsForJobsAsync(jobIds);
        // "N" format (no dashes) -- matches how JobMasterLoggerExtensions stores ReferenceId for every
        // JobExecution-category log (referenceId.ToString("N")).
        var jobLogs = await logsRepo.QueryForReferenceIdsAsync(
            JobMasterLogCategory.JobExecution, jobIds.Select(id => id.ToString("N")).ToList());

        // Only delete what the target confirmed; the rest stays held here and is retried once its lock expires.
        var confirmedIds = await intakeService.BulkInsertIfNotExistsAsync(jobs, executions, jobLogs);
        var confirmedSet = new HashSet<Guid>(confirmedIds);
        var notConfirmed = jobIds.Count(id => !confirmedSet.Contains(id));
        if (notConfirmed > 0)
        {
            Logger.Error(
                $"{notConfirmed} job(s) could not be confirmed on target cluster '{targetClusterId}'. " +
                "They were kept here and will be retried.",
                JobMasterLogCategory.Cluster,
                BackgroundAgentWorker.ClusterConnConfig.ClusterId);
        }

        if (confirmedIds.Count > 0)
        {
            await jobsRepo.DeleteByIdsAsync(confirmedIds);
        }

        var confirmedIdStrings = new HashSet<string>(confirmedIds.Select(id => id.ToString("N")));
        var confirmedJobLogs = jobLogs.Where(l => l.ReferenceId != null && confirmedIdStrings.Contains(l.ReferenceId)).ToList();
        if (confirmedJobLogs.Count > 0)
        {
            await logsRepo.DeleteByIdsAsync(confirmedJobLogs.Select(l => l.Id).ToList());
        }
    }

    // Archived clusters only get the odd late job; Migrating ones are draining real traffic.
    protected override TimeSpan DefaultSucceedInterval =>
        clusterConfigService.Get()?.ClusterMode == ClusterConfigurationRecordMode.Archived ? TimeSpan.FromMinutes(2.5) : TimeSpan.FromSeconds(30);
}
