using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Engine.Abstractions;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.ScanPlans;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;
using JobMaster.Sdk.Utils.Clock;

namespace JobMaster.Engine.Background.Runners.JobAndRecurringScheduleLifeCycleControl;

/// <summary>
/// Detects jobs whose <c>ProcessDeadline</c> has expired while they are held on master
/// (i.e. not currently owned by an active or completing bucket) and bulk-updates them
/// to the <c>HeldOnMaster</c> status so the scheduler can re-evaluate and re-assign them.
/// Uses a scan-plan with slot-based distributed locking to coordinate safely across
/// multiple coordinator workers. Active-bucket jobs are always excluded from the update.
/// Runs approximately every <see cref="JobMasterRunner.SucceedInterval"/>, adjusted by the scan plan.
/// </summary>
internal class HeldOnMasterDeadlineTimeoutJobsRunner : JobMasterRunner, IHeldOnMasterDeadlineTimeoutJobsRunner
{
    private readonly IMasterJobsService masterJobsService;
    private readonly IMasterDistributedLockerService masterDistributedLockerService;
    private readonly IMasterBucketsService masterBucketsService;
    
    private ScanPlanResult? lastScanPlanResult;
    
    private readonly JobMasterLockKeys lockKeys;
    
    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromMinutes(1);
    
    public HeldOnMasterDeadlineTimeoutJobsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) 
        : base(backgroundAgentWorker)
    {
        masterJobsService = backgroundAgentWorker.GetClusterAwareService<IMasterJobsService>();
        masterDistributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        
        lockKeys = JobMasterLockKeys.For(backgroundAgentWorker.ClusterConnConfig.ClusterId);
    }
    
    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (BackgroundAgentWorker.GracefulStopRequested)
        {
            return OnTickResult.Skipped(this);
        }

        var utcNow = DateTime.UtcNow;
        var durationToLock = JobMasterConstants.DurationToLockRecords;
        var cutOffTime = utcNow.Add(durationToLock).AddSeconds(-30);

        var bucketQueryCriteria = new MasterBucketQueryCriteria()
        {
            Statuses = new List<BucketRecordStatus>()
            {
                BucketRecordStatus.Active,
                BucketRecordStatus.Completing
            }
        };

        var activeBuckets = await masterBucketsService.QueryAsync(bucketQueryCriteria, JobMasterConstants.BucketFastAllowDiscrepancy);
        var activeBucketIds = activeBuckets.Select(b => b.Id).ToList();
        
        var jobQueryCriteria = new JobQueryCriteria()
        {
            CountLimit = BackgroundAgentWorker.TransferBatchSize,
            ProcessDeadlineTo = JobMasterClock.NowUtcWithMaxSkewTolerance(),
            Offset = 0,
            ExcludeBucketIds = activeBucketIds,
            SortBy = new SortByCriteria()
            {
                Property = nameof(JobRecord.ProcessDeadline),
                Ascending = true,
            },
        };
        
        if (lastScanPlanResult == null || lastScanPlanResult.ShouldCalculateAgain())
        {
            var countJobs = masterJobsService.Count(jobQueryCriteria);
            var workerCount = await BackgroundAgentWorker.WorkerClusterOperations.CountActiveCoordinatorWorkersAsync();
            if (workerCount <= 0)
            {
                workerCount = 1;
            }
            
            lastScanPlanResult = ScanPlanner.ComputeScanPlanHalfWindow(
                countJobs,
                workerCount,
                BackgroundAgentWorker.TransferBatchSize,
                JobMasterConstants.JobProcessDeadlineDefaultDuration,
                lockerLane:1);
        }
        jobQueryCriteria.CountLimit = lastScanPlanResult.BatchSize;
        
        var lockSlot = JobMasterRandomUtil.GetInt(lastScanPlanResult.LockerMin, lastScanPlanResult.LockerMax + 1);
        
        var lockToken = masterDistributedLockerService.TryLock(lockKeys.ProcessDeadlineTimeoutLock(lockSlot), durationToLock.Add(TimeSpan.FromMinutes(1)));
        if (lockToken == null)
        {
            return OnTickResult.Locked(TimeSpan.FromSeconds(10));
        }

        try
        {
            var jobs = await masterJobsService.AcquireAndFetchAsync(jobQueryCriteria, utcNow.Add(durationToLock));
            if (jobs.Count <= 0)
            {
                return OnTickResult.Skipped(TimeSpan.FromMinutes(2));
            }

            var eligibleJobs = jobs
                .Where(j => !j.Status.IsFinalStatus())
                .ToList();

            if (eligibleJobs.Count < jobs.Count)
            {
                Logger.Warn($"Skipping {jobs.Count - eligibleJobs.Count} final-status jobs.", JobMasterLogCategory.AgentWorker, BackgroundAgentWorker.AgentWorkerId);
            }

            Logger.Info($"HeldOnMasterDeadlineTimeoutJobsRunner: Marking {eligibleJobs.Count} jobs as HeldOnMaster. JobIds: {string.Join(", ", eligibleJobs.Select(x => x.Id.ToBase64()).Take(10))}", JobMasterLogCategory.AgentWorker, BackgroundAgentWorker.AgentWorkerId);

            var maxBatchSize = OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(BackgroundAgentWorker.ClusterConnConfig.ClusterId);
            var partitions = eligibleJobs.Select(j => j.Id).ToList().Partition(maxBatchSize);
            foreach (var partition in partitions)
            {
                if (ct.IsCancellationRequested || cutOffTime <= DateTime.UtcNow)
                {
                    Logger.Warn($"Runner timeout or cancellation — stopping bulk update early.", JobMasterLogCategory.AgentWorker, BackgroundAgentWorker.AgentWorkerId);
                    break;
                }

                await masterJobsService.BulkUpdateAsync(BulkJobUpdateRequests.HeldOnMaster(partition.ToList()));
            }

            return OnTickResult.Success(lastScanPlanResult.Interval);
        }
        finally
        {
            masterDistributedLockerService.ReleaseLock(lockKeys.ProcessDeadlineTimeoutLock(lockSlot), lockToken);
        }
    }
}
