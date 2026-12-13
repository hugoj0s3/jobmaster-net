using JobMaster.Sdk;
using JobMaster.Sdk.Utils;
using System.Text;
using JobMaster.Sdk.Services;
using JobMaster.NatsJetStream.Agents;
using JobMaster.Sdk.Runners;
using NATS.Client.Core;
using NATS.Client.JetStream;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;

namespace JobMaster.NatsJetStream.Background;

internal sealed class NatsJetStreamSavePendingJobsRunner : NatsJetStreamRunnerBase<JobRecord>, ISavePendingJobsRunner
{
    private readonly IMasterJobsService masterJobsService;
    private readonly IMasterClusterConfigurationService masterClusterConfigurationService;
    private IJobSavePendingOperation? savePendingOperation;


    public NatsJetStreamSavePendingJobsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        masterJobsService = backgroundAgentWorker.GetClusterAwareService<IMasterJobsService>();
        masterClusterConfigurationService = backgroundAgentWorker.GetClusterAwareService<IMasterClusterConfigurationService>();
    }

    protected override string GetRunnerDescription() => "SavePendingJob";

    protected override IReadOnlyCollection<BucketRecordStatus> ValidBucketStatuses()
        => new[] { BucketRecordStatus.Active, BucketRecordStatus.Completing };

    protected override string GetFullBucketAddressId(string bucketId)
        => FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(bucketId);

    protected override bool LostRisk() => true;

    protected override JobRecord Deserialize(string json)
        => AgentMessagePayloadMapper.DeserializeJob(json);

    protected override async Task<bool> ShouldAckAfterLockAsync(JobRecord payload, CancellationToken ct)
    {
        var exists = await masterJobsService.GetAsync(payload.Id);
        return exists is not null;
    }

    protected override async Task ProcessPayloadAsync(JobRecord job, MsgAckGuard ackGuard)
    {
        if (savePendingOperation is null)
        {
            savePendingOperation = this.BackgroundAgentWorker.CreateJobSavePendingOperation(this.BucketId!);
        }
        
        var configuration = masterClusterConfigurationService.Get();
        var transientThreshold = configuration?.TransientThreshold ?? TimeSpan.FromMinutes(5);
        
        DateTime cutOffDate = DateTime.UtcNow.Add(transientThreshold);

        var currentRunnerBucket = masterBucketsService.Get(BucketId!, JobMasterConstants.BucketFastAllowDiscrepancy);
        var targetBucket = await savePendingOperation.AssignAsync(currentRunnerBucket, job, cutOffDate);

        // Not on master: nak, so the message comes back.
        if (!await savePendingOperation.SaveAndDispatchAsync(job, targetBucket))
        {
            await ackGuard.TryNakFailAsync();
        }
    }
    
}