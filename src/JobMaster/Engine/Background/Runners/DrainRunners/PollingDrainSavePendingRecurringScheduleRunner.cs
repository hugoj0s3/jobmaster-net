using JobMaster.Sdk;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Background.SavePendingRecurringSchedules;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Abstractions.Background.SavePendingJobs;

namespace JobMaster.Engine.Background.Runners.DrainRunners;

internal class PollingDrainSavePendingRecurringScheduleRunner : BucketRunner, IDrainSavePendingRecurringScheduleRunner
{
    private readonly IAgentJobsDispatcherService agentJobsDispatcherService;
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IRecurringScheduleSavePendingOperation savePendingOperation;

    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromSeconds(3);

    public PollingDrainSavePendingRecurringScheduleRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        agentJobsDispatcherService = backgroundAgentWorker.GetClusterAwareService<IAgentJobsDispatcherService>();
        masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        savePendingOperation = backgroundAgentWorker.CreateRecurringScheduleSavePendingOperation();
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (string.IsNullOrEmpty(BucketId))
        {
            return OnTickResult.Skipped(this);
        }
        
        var bucket = masterBucketsService.Get(BucketId!, JobMasterConstants.BucketFastAllowDiscrepancy);
        if (bucket == null || bucket.Status != BucketRecordStatus.Draining)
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
            return OnTickResult.Skipped(TimeSpan.FromMinutes(1));
        }

        var saved = await savePendingOperation.SaveAndAckAsync(bucket, leasedSchedules);
        return saved ? OnTickResult.Success(this) : OnTickResult.Failed(this);
    }
}
