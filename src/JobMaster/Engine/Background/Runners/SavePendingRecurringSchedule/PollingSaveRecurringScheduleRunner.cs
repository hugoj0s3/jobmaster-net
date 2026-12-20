using JobMaster.Sdk;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Background.SavePendingRecurringSchedules;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Abstractions.Background.SavePendingJobs;

namespace JobMaster.Engine.Background.Runners.SavePendingRecurringSchedule;

/// <summary>
/// Saves the <c>PendingSave</c> recurring schedules queued for a specific bucket on master.
/// Must be activated via <see cref="JobMaster.Sdk.Runners.BucketRunner.DefineBucket"/> before ticking; skips immediately
/// if no bucket ID is set or the bucket is not in an Active or Completing state.
/// Each tick leases a batch and hands it to <see cref="RecurringScheduleSavePendingOperation.SaveAndAckAsync"/>;
/// a message not acked is leased again once its lease ends.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/> while the bucket is healthy.
/// </summary>
internal class PollingSaveRecurringScheduleRunner : BucketRunner, ISaveRecurringSchedulerRunner
{
    private readonly TimeSpan interval = TimeSpan.FromSeconds(2.5);

    private readonly IAgentJobsDispatcherService agentJobsDispatcherService;
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IRecurringScheduleSavePendingOperation savePendingOperation;
    
    public PollingSaveRecurringScheduleRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        agentJobsDispatcherService = backgroundAgentWorker.GetClusterAwareService<IAgentJobsDispatcherService>();
        masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        savePendingOperation = backgroundAgentWorker.CreateRecurringScheduleSavePendingOperation();
    }
    
    protected override TimeSpan DefaultSucceedInterval => interval;

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (string.IsNullOrEmpty(BucketId))
        {
            return OnTickResult.Skipped(this);
        }
        
        var bucket = masterBucketsService.Get(BucketId!, JobMasterConstants.BucketFastAllowDiscrepancy);
        if (bucket == null || (bucket.Status != BucketRecordStatus.Active && bucket.Status != BucketRecordStatus.Completing))
        {
            return OnTickResult.Skipped(this);
        }

        var leasedSchedules = await agentJobsDispatcherService.LeaseSavePendingRecurAsync(
            bucket.GetAgentConnectionId(),
            BucketId!,
            BackgroundAgentWorker.BucketBufferSize,
            JobSavePendingOperation.LeaseFor(BackgroundAgentWorker.BucketBufferSize));

        if (leasedSchedules.Count <= 0)
        {
            return OnTickResult.Skipped(TimeSpan.FromSeconds(1));
        }

        var saved = await savePendingOperation.SaveAndAckAsync(bucket, leasedSchedules);
        return saved ? OnTickResult.Success(this) : OnTickResult.Failed(this);
    }

}
