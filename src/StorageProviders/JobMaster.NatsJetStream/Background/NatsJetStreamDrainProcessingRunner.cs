using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Background.Runners;
using JobMaster.Engine.Abstractions.Background.SavePendingJobs;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Serialization;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.Runners.SavePendingJobs;
using JobMaster.Engine.Repositories;
using NATS.Client.JetStream;

namespace JobMaster.NatsJetStream.Background;

internal class NatsJetStreamDrainProcessingRunner : NatsJetStreamRunnerBase<JobRawModel>, IDrainProcessingJobsRunner
{
    private IMasterDistributedLockerService masterDistributedLockerService;
    private JobMasterLockKeys jobmasterBaseLockKeys = null!;
    private readonly IMasterJobsService masterJobsService;
    private JobSavePendingOperation? savePendingOperation;

    public NatsJetStreamDrainProcessingRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        masterDistributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        jobmasterBaseLockKeys = new JobMasterLockKeys(backgroundAgentWorker.ClusterConnConfig.ClusterId);
        masterJobsService = backgroundAgentWorker.GetClusterAwareService<IMasterJobsService>();
    }


    protected override string GetFullBucketAddressId(string bucketId) => FullBucketAddressIdsUtil.GetJobProcessingBucketAddress(bucketId);

    protected override bool LostRisk() => false;

    protected override string GetRunnerDescription() => "DrainProcessingJob";

    protected override IReadOnlyCollection<BucketStatus> ValidBucketStatuses() => new[] { BucketStatus.Draining };

    protected override JobRawModel Deserialize(string json) => InternalJobMasterSerializer.Deserialize<JobRawModel>(json);

    protected override async Task ProcessPayloadAsync(JobRawModel job, MsgAckGuard ackGuard)
    {
        if (savePendingOperation is null)
        {
            savePendingOperation = new JobSavePendingOperation(this.BackgroundAgentWorker, this.BucketId!);
        }
        
        // Acked even when not held: the job is on master, and the deadline check brings it back.
        await savePendingOperation.HoldDrainedJobsOnMasterAsync(new List<JobRawModel> { job });
    }

    protected override async Task<bool> ShouldAckAfterLockAsync(JobRawModel payload, CancellationToken ct)
    {
        var exists = await masterJobsService.GetAsync(payload.Id);
        return exists is not null;
    }

}