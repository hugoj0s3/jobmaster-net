using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions.Background.SavePendingRecurringSchedules;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background;
using JobMaster.Engine.Repositories;
using NATS.Client.JetStream;
using JobMaster.Sdk.Serialization;
using JobMaster.Sdk.Models;

namespace JobMaster.NatsJetStream.Background;

internal sealed class NatsJetStreamDrainSavePendingRecurringScheduleRunner
    : NatsJetStreamRunnerBase<RecurringScheduleRecord>, IDrainSavePendingRecurringScheduleRunner
{
    private readonly IMasterRecurringSchedulesService masterRecurringSchedulesService;
    private readonly IRecurringScheduleSavePendingOperation savePendingOperation;

    public NatsJetStreamDrainSavePendingRecurringScheduleRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        masterRecurringSchedulesService = backgroundAgentWorker.GetClusterAwareService<IMasterRecurringSchedulesService>();
        savePendingOperation = backgroundAgentWorker.CreateRecurringScheduleSavePendingOperation();
    }

    protected override string GetFullBucketAddressId(string bucketId)
        => FullBucketAddressIdsUtil.GetRecurringScheduleSavePendingBucketAddress(bucketId);

    protected override bool LostRisk() => true;

    protected override string GetRunnerDescription() => "SavePendingRecurringSchedule";

    protected override IReadOnlyCollection<BucketRecordStatus> ValidBucketStatuses()
        => new[] { BucketRecordStatus.Draining };

    protected override RecurringScheduleRecord Deserialize(string json)
        => AgentMessagePayloadMapper.DeserializeRecurringSchedule(json);

    protected override async Task ProcessPayloadAsync(RecurringScheduleRecord recurring, MsgAckGuard ackGuard)
    {
        // Not on master: nak, so the message comes back.
        if (!await savePendingOperation.SaveAsync(recurring))
        {
            await ackGuard.TryNakFailAsync();
        }
    }

    protected override async Task<bool> ShouldAckAfterLockAsync(RecurringScheduleRecord payload, CancellationToken ct)
    {
        var existing = await masterRecurringSchedulesService.GetAsync(payload.Id);
        return existing is not null;
    }
    
}
