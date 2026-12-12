using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Services;
using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions.Background.SavePendingRecurringSchedules;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Repositories;
using NATS.Client.JetStream;
using JobMaster.Sdk.Serialization;
using JobMaster.Sdk.Models;

namespace JobMaster.NatsJetStream.Background;

internal class NatsJetStreamSaveRecurringScheduleRunner : NatsJetStreamRunnerBase<RecurringScheduleRecord>, ISaveRecurringSchedulerRunner
{
    private readonly IMasterRecurringSchedulesService masterRecurringSchedulesService;
    private readonly IRecurringSchedulePlanner recurringSchedulePlanner;
    private readonly IMasterDistributedLockerService distributedLockerService;
    private readonly JobMasterLockKeys lockKeys;
    private readonly RecurringScheduleSavePendingOperation savePendingOperation;
    
    public NatsJetStreamSaveRecurringScheduleRunner(IEngineAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        masterRecurringSchedulesService = BackgroundAgentWorker.GetClusterAwareService<IMasterRecurringSchedulesService>();
        recurringSchedulePlanner = backgroundAgentWorker.GetClusterAwareService<IRecurringSchedulePlanner>();
        distributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        lockKeys = new JobMasterLockKeys(backgroundAgentWorker.ClusterConnConfig.ClusterId);
        savePendingOperation = new RecurringScheduleSavePendingOperation(backgroundAgentWorker);
    }

    protected override string GetFullBucketAddressId(string bucketId) => FullBucketAddressIdsUtil.GetRecurringScheduleSavePendingBucketAddress(bucketId);
    protected override bool LostRisk() => true;
    protected override string GetRunnerDescription() => "SaveRecurringSchedule";

    protected override IReadOnlyCollection<BucketRecordStatus> ValidBucketStatuses() => new[] { BucketRecordStatus.Active, BucketRecordStatus.Completing };

    protected override RecurringScheduleRecord Deserialize(string json)
    {
        return AgentMessagePayloadMapper.DeserializeRecurringSchedule(json);
    }

    protected override async Task ProcessPayloadAsync(RecurringScheduleRecord payload, MsgAckGuard ackGuard)
    {
        // Not on master: nak, so the message comes back.
        if (!await savePendingOperation.SaveAsync(payload))
        {
            await ackGuard.TryNakFailAsync();
        }
    }

    protected override async Task<bool> ShouldAckAfterLockAsync(RecurringScheduleRecord payload, CancellationToken ct)
    {
        var exists = await masterRecurringSchedulesService.GetAsync(payload.Id);
        return exists is not null;
    }
}