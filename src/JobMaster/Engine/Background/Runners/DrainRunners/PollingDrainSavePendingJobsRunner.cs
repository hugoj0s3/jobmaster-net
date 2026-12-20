using JobMaster.Sdk;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Background.SavePendingJobs;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Background.Runners.SavePendingJobs;

namespace JobMaster.Engine.Background.Runners.DrainRunners;

/// <summary>
/// Saves the <c>PendingSave</c> jobs of a draining bucket on master, all held on master, and acks their messages
/// (<see cref="JobSavePendingOperation.SaveAndAckAsync"/>). Skips if no bucket ID is set or the bucket is not in
/// <c>Draining</c> status; a message not acked is leased again once its lease ends.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class PollingDrainSavePendingJobsRunner : DrainJobsRunnerBase, IDrainSavePendingJobsRunner
{
    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromSeconds(3);
    public override TimeSpan WarmUpInterval => TimeSpan.FromSeconds(2.5);

    protected IJobSavePendingOperation? savePendingOperation;

    public PollingDrainSavePendingJobsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
    }
    
    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (string.IsNullOrEmpty(BucketId))
        {
            return OnTickResult.Skipped(this);
        }
        
        if (savePendingOperation is null)
        {
            savePendingOperation = BackgroundAgentWorker.CreateJobSavePendingOperation(BucketId!);
        }
        
        var bucket = masterBucketsService.Get(BucketId!, JobMasterConstants.BucketFastAllowDiscrepancy);
        
        if (bucket == null || bucket.Status != BucketRecordStatus.Draining)
        {
            return OnTickResult.Skipped(this);
        }

        var leasedJobs = await agentJobsDispatcherService.LeaseSavePendingJobsAsync(
            bucket.GetAgentConnectionId(),
            BucketId!,
            BackgroundAgentWorker.BucketBufferSize,
            JobSavePendingOperation.LeaseFor(BackgroundAgentWorker.BucketBufferSize));

        if (leasedJobs.Count <= 0)
        {
            return OnTickResult.Skipped(TimeSpan.FromMinutes(1));
        }

        // A draining bucket takes no new work: every job is held on master (no bucket assignments).
        foreach (var job in leasedJobs.Select(x => x.Job))
        {
            job.MarkAsHeldOnMaster();
        }

        var saved = await savePendingOperation.SaveAndAckAsync(bucket, leasedJobs, new Dictionary<Guid, BucketRecord>());
        return saved ? OnTickResult.Success(this) : OnTickResult.Failed(this);
    }
}
