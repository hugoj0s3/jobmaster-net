using JobMaster.NatsJetStream.Agents;
using JobMaster.NatsJetStream.Background;
using JobMaster.Sdk;
using JobMaster.Sdk.Runners;

namespace JobMaster.NatsJetStream;

// An agent transport only: a cluster's master storage needs queries NATS doesn't offer.
internal sealed class NatsJetStreamStorageProvider : IAgentStorageProvider
{
    public string RepoType => NatsJetStreamConstants.RepoType;

    public void RegisterAgent(IAgentProviderBuilder builder)
    {
        builder.SetThrottling(
            maxBatchSize: NatsJetStreamConstants.MaxBatchSize,
            internalThrottler: new OperationThrottlerSettingsTemplate(250, 1000),
            schedulingThrottler: new OperationThrottlerSettingsTemplate(500, 250));

        builder.AddFingerprintResolver<NatsJetStreamAgentRawFingerprintResolver>();
        builder.AddRawMessagesDispatcher<NatsJetStreamRawMessagesDispatcherRepository, NatsJetStreamRawMessagesDispatcherRepository>();

        builder.AddBucketRunner<IJobsExecutionRunner, NatsJetStreamJobsExecutionRunner>();
        builder.AddBucketRunner<ISavePendingJobsRunner, NatsJetStreamSavePendingJobsRunner>();
        builder.AddBucketRunner<IDrainSavePendingJobsRunner, NatsJetStreamDrainSavePendingJobsRunner>();
        builder.AddBucketRunner<IDrainProcessingJobsRunner, NatsJetStreamDrainProcessingRunner>();
        builder.AddBucketRunner<IDrainSavePendingRecurringScheduleRunner, NatsJetStreamDrainSavePendingRecurringScheduleRunner>();
        builder.AddBucketRunner<ISaveRecurringSchedulerRunner, NatsJetStreamSaveRecurringScheduleRunner>();
    }
}
