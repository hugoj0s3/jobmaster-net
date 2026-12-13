using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions.Background.SavePendingJobs;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.Runners.SavePendingJobs;
using JobMaster.Engine.Repositories;
using NATS.Client.JetStream;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;

namespace JobMaster.NatsJetStream.Background;

internal class NatsJetStreamDrainSavePendingJobsRunner : NatsJetStreamRunnerBase<JobRecord>, IDrainSavePendingJobsRunner
{
    private readonly IMasterJobsService masterJobsService;
    private IJobSavePendingOperation? savePendingOperation;
    
    public NatsJetStreamDrainSavePendingJobsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker, IMasterJobsService masterJobsService) : base(backgroundAgentWorker)
    {
        this.masterJobsService = masterJobsService;
    }


    protected override string GetFullBucketAddressId(string bucketId) => FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(bucketId);

    protected override bool LostRisk() => true;

    protected override string GetRunnerDescription() => "DrainSavePendingJob";

    protected override IReadOnlyCollection<BucketRecordStatus> ValidBucketStatuses()
        => new[] { BucketRecordStatus.Draining };

    protected override JobRecord Deserialize(string json)
    {
        return AgentMessagePayloadMapper.DeserializeJob(json);
    }

    protected override async Task ProcessPayloadAsync(JobRecord payload, MsgAckGuard ackGuard)
    {
        if (savePendingOperation is null)
        {
            savePendingOperation = this.BackgroundAgentWorker.CreateJobSavePendingOperation(BucketId!);
        }
        
        // A draining bucket takes no new work: held on master, nothing to dispatch. Not on master: nak.
        payload.MarkAsHeldOnMaster();
        if (!await savePendingOperation.SaveAndDispatchAsync(payload, targetBucket: null))
        {
            await ackGuard.TryNakFailAsync();
        }
    }

    protected override async Task<bool> ShouldAckAfterLockAsync(JobRecord payload, CancellationToken ct)
    {
        var exists = await masterJobsService.GetAsync(payload.Id);
        return exists is not null;
    }
    
}