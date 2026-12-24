using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Engine.Abstractions;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.ScanPlans;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

namespace JobMaster.Engine.Background.Runners.JobAndRecurringScheduleLifeCycleControl;

/// <summary>
/// Fast-path planner for recurring schedules that were just inserted.
/// Dequeues schedule IDs from <c>IRecentlyInsertedRecurringScheduleQueue</c> and
/// immediately plans their first job occurrences, bypassing the coverage-based scan used
/// by <see cref="ScheduleRecurringJobsRunner"/>. If the distributed lock cannot be acquired,
/// the IDs are re-enqueued for the next tick.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class RecentlyInsertedScheduleRecurringJobsRunner : JobMasterRunner, IRecentlyInsertedScheduleRecurringJobsRunner
{
    private readonly IMasterRecurringSchedulesService masterRecurringSchedulesService;
    private readonly IRecurringSchedulePlanner recurringSchedulePlanner;
    private readonly IRecentlyInsertedRecurringScheduleQueue queue;
    private readonly IMasterDistributedLockerService distributedLockerService;
    private readonly JobMasterLockKeys lockKeys;

    private const int MinPartitionLockId = 5 * ScanPlanner.LaneWidth + 1;

    public RecentlyInsertedScheduleRecurringJobsRunner(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        masterRecurringSchedulesService = backgroundAgentWorker.GetClusterAwareService<IMasterRecurringSchedulesService>();
        recurringSchedulePlanner = backgroundAgentWorker.GetClusterAwareService<IRecurringSchedulePlanner>();
        queue = backgroundAgentWorker.GetClusterAwareService<IRecentlyInsertedRecurringScheduleQueue>();
        distributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        lockKeys = JobMasterLockKeys.For(backgroundAgentWorker.ClusterConnConfig.ClusterId);
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        var countWorkers = await BackgroundAgentWorker.WorkerClusterOperations.CountWorkersAsync();
        var maxLockSlot = MinPartitionLockId + countWorkers + 1;
        var lockSlot = JobMasterRandomUtil.GetInt(MinPartitionLockId, maxLockSlot);
        var ids = queue.Dequeue(BackgroundAgentWorker.TransferBatchSize);
        if (ids.Count == 0)
        {
            return OnTickResult.Skipped(TimeSpan.FromSeconds(1));
        }

        var utcNow = DateTime.UtcNow;
        var durationToLock = JobMasterConstants.DurationToLockRecords;

        var lockToken = distributedLockerService.TryLock(
            lockKeys.RecurringSchedulerLock(lockSlot),
            durationToLock.Add(TimeSpan.FromMinutes(1)));

        if (lockToken == null)
        {
            foreach (var id in ids)
            {
                queue.Enqueue(id);
            }
            return OnTickResult.Locked(TimeSpan.FromSeconds(1));
        }

        IList<RecurringScheduleRecord> recurringSchedules;
        try
        {
            recurringSchedules = await masterRecurringSchedulesService.AcquireAndFetchByIdsAsync(
                ids.ToList(),
                utcNow.Add(durationToLock));
        }
        finally
        {
            distributedLockerService.ReleaseLock(lockKeys.RecurringSchedulerLock(lockSlot), lockToken);
        }

        foreach (var schedule in recurringSchedules)
        {
            if (ct.IsCancellationRequested)
            {
                break;
            }

            await recurringSchedulePlanner.ScheduleNextJobsAsync(schedule);
        }

        Logger.Debug($"Recently inserted recurring schedules planned: {recurringSchedules.Count}/{ids.Count}", JobMasterLogCategory.RecurringSchedule);

        return OnTickResult.Success(this);
    }

    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromSeconds(1);
}
