using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Background.Runners;
using JobMaster.Engine.Abstractions.Background.SavePendingJobs;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Serialization;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.Runners.SavePendingJobs;
using JobMaster.Engine.Repositories;
using NATS.Client.JetStream;

namespace JobMaster.NatsJetStream.Background;

internal class NatsJetStreamDrainSavePendingJobsRunner : NatsJetStreamRunnerBase<JobRawModel>, IDrainSavePendingJobsRunner
{
    private readonly IMasterJobsService masterJobsService;
    private JobSavePendingOperation? savePendingOperation;
    
    public NatsJetStreamDrainSavePendingJobsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker, IMasterJobsService masterJobsService) : base(backgroundAgentWorker)
    {
        this.masterJobsService = masterJobsService;
    }


    protected override string GetFullBucketAddressId(string bucketId) => FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(bucketId);

    protected override bool LostRisk() => true;

    protected override string GetRunnerDescription() => "DrainSavePendingJob";

    protected override IReadOnlyCollection<BucketStatus> ValidBucketStatuses()
        => new[] { BucketStatus.Draining };

    protected override JobRawModel Deserialize(string json)
    {
        return InternalJobMasterSerializer.Deserialize<JobRawModel>(json);
    }

    protected override async Task ProcessPayloadAsync(JobRawModel payload, MsgAckGuard ackGuard)
    {
        if (savePendingOperation is null)
        {
            savePendingOperation = new JobSavePendingOperation(this.BackgroundAgentWorker, BucketId!);
        }
        
        // A draining bucket takes no new work: held on master, nothing to dispatch. Not on master: nak.
        payload.MarkAsHeldOnMaster();
        if (!await savePendingOperation.SaveAndDispatchAsync(payload, targetBucket: null))
        {
            await ackGuard.TryNakFailAsync();
        }
    }

    protected override async Task<bool> ShouldAckAfterLockAsync(JobRawModel payload, CancellationToken ct)
    {
        var exists = await masterJobsService.GetAsync(payload.Id);
        return exists is not null;
    }
    
}