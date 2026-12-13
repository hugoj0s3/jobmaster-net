using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions.Background.SavePendingJobs;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background.Runners.SavePendingJobs;
using JobMaster.Engine.Repositories;
using NATS.Client.JetStream;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;

namespace JobMaster.NatsJetStream.Background;

internal class NatsJetStreamDrainProcessingRunner : NatsJetStreamRunnerBase<JobRecord>, IDrainProcessingJobsRunner
{
    private IMasterDistributedLockerService masterDistributedLockerService;
    private JobMasterLockKeys jobmasterBaseLockKeys = null!;
    private readonly IMasterJobsService masterJobsService;
    private IJobSavePendingOperation? savePendingOperation;

    public NatsJetStreamDrainProcessingRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        masterDistributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        jobmasterBaseLockKeys = new JobMasterLockKeys(backgroundAgentWorker.ClusterConnConfig.ClusterId);
        masterJobsService = backgroundAgentWorker.GetClusterAwareService<IMasterJobsService>();
    }


    protected override string GetFullBucketAddressId(string bucketId) => FullBucketAddressIdsUtil.GetJobProcessingBucketAddress(bucketId);

    protected override bool LostRisk() => false;

    protected override string GetRunnerDescription() => "DrainProcessingJob";

    protected override IReadOnlyCollection<BucketRecordStatus> ValidBucketStatuses() => new[] { BucketRecordStatus.Draining };

    protected override JobRecord Deserialize(string json) => AgentMessagePayloadMapper.DeserializeJob(json);

    protected override async Task ProcessPayloadAsync(JobRecord job, MsgAckGuard ackGuard)
    {
        if (savePendingOperation is null)
        {
            savePendingOperation = this.BackgroundAgentWorker.CreateJobSavePendingOperation(this.BucketId!);
        }
        
        // Acked even when not held: the job is on master, and the deadline check brings it back.
        await savePendingOperation.HoldDrainedJobsOnMasterAsync(new List<JobRecord> { job });
    }

    protected override async Task<bool> ShouldAckAfterLockAsync(JobRecord payload, CancellationToken ct)
    {
        var exists = await masterJobsService.GetAsync(payload.Id);
        return exists is not null;
    }

}