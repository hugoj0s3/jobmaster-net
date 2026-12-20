using JobMaster.Sdk;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.ScanPlans;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Background.Runners.JobAndRecurringScheduleLifeCycleControl;

/// <summary>
/// Plans the next job occurrences for Active recurring schedules whose planning coverage
/// is about to expire. Only runs when the cluster is in <c>ClusterMode.Active</c>.
/// Uses a scan-plan with slot-based distributed locking to coordinate safely across
/// multiple coordinator workers. Delegates to <c>IRecurringSchedulePlanner</c> per schedule.
/// Runs approximately every <see cref="JobMasterRunner.SucceedInterval"/>, adjusted by the scan plan.
/// </summary>
internal class ScheduleRecurringJobsRunner : JobMasterRunner, IScheduleRecurringJobsRunner
{
    private IMasterRecurringSchedulesService masterRecurringSchedulesService;
    private IMasterClusterConfigurationService masterClusterConfigurationService;
    private IRecurringSchedulePlanner recurringSchedulePlanner;
    private ScanPlanResult? lastScanPlanResult;
    private JobMasterLockKeys lockKeys;
    private IMasterDistributedLockerService distributedLockerService;
    
    public ScheduleRecurringJobsRunner(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        lockKeys = new JobMasterLockKeys(backgroundAgentWorker.ClusterConnConfig.ClusterId);
        masterRecurringSchedulesService = backgroundAgentWorker.GetClusterAwareService<IMasterRecurringSchedulesService>();
        masterClusterConfigurationService = backgroundAgentWorker.GetClusterAwareService<IMasterClusterConfigurationService>();
        recurringSchedulePlanner = backgroundAgentWorker.GetClusterAwareService<IRecurringSchedulePlanner>();
        distributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        var configuration = masterClusterConfigurationService.Get();
        if (configuration?.ClusterMode != ClusterConfigurationRecordMode.Active)
        {
            return OnTickResult.Skipped(TimeSpan.FromMinutes(2));
        }
        
        var transientThreshold = configuration?.TransientThreshold ?? TimeSpan.FromMinutes(5);

        var utcNow = DateTime.UtcNow;
        var durationToLock = JobMasterConstants.DurationToLockRecords;
        var cutOffTime = utcNow.Add(durationToLock).AddSeconds(-30);
        
        var recurringScheduleQueryCriteria = new RecurringScheduleQueryCriteria()
        {
            CountLimit = BackgroundAgentWorker.TransferBatchSize,
            Status = RecurringScheduleRecordStatus.Active,
            CoverageUntil = utcNow.Add(transientThreshold),
            Offset = 0,
            SortBy = new SortByCriteria()
            {
                Property = nameof(RecurringScheduleRecord.LastPlanCoverageUntil),
                Ascending = false,
            }
        };

        if (lastScanPlanResult == null || lastScanPlanResult.ShouldCalculateAgain())
        {
            var count = await masterRecurringSchedulesService.ProbeCountForAcquireAsync(recurringScheduleQueryCriteria);
            var workerCount = await BackgroundAgentWorker.WorkerClusterOperations.CountActiveCoordinatorWorkersAsync();
            if (workerCount <= 0)
            {
                workerCount = 1;
            }
            
            lastScanPlanResult = ScanPlanner.ComputeScanPlanHalfWindow(
                count,
                workerCount,
                BackgroundAgentWorker.TransferBatchSize,
                transientThreshold,
                lockerLane:2);
        }
        recurringScheduleQueryCriteria.CountLimit = lastScanPlanResult.BatchSize;
        
        var lockSlot = JobMasterRandomUtil.GetInt(lastScanPlanResult.LockerMin, lastScanPlanResult.LockerMax + 1);

        var lockToken = distributedLockerService.TryLock(lockKeys.RecurringSchedulerLock(lockSlot), durationToLock.Add(TimeSpan.FromMinutes(1)));
        if (lockToken == null)
        {
            return OnTickResult.Locked(TimeSpan.FromSeconds(10));
        }

        try
        {
            var recurringSchedules = await masterRecurringSchedulesService.AcquireAndFetchAsync(recurringScheduleQueryCriteria, utcNow.Add(durationToLock));
            if (recurringSchedules.Count <= 0)
            {
                return OnTickResult.Skipped(TimeSpan.FromMinutes(2));
            }

            foreach (var recurringSchedule in recurringSchedules)
            {
                if (cutOffTime <= DateTime.UtcNow)
                {
                    break;
                }

                if (ct.IsCancellationRequested)
                {
                    break;
                }

                await recurringSchedulePlanner.ScheduleNextJobsAsync(recurringSchedule);
            }

            return OnTickResult.Success(lastScanPlanResult.Interval);
        }
        finally
        {
            distributedLockerService.ReleaseLock(lockKeys.RecurringSchedulerLock(lockSlot), lockToken);
        }
    }

    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromSeconds(10);
}