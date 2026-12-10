using JobMaster.NatsJetStream.Agents;
using JobMaster.NatsJetStream.Background;
using JobMaster.Engine;
using JobMaster.Engine.Abstractions.Background.Runners;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Ioc.Setup;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.NatsJetStream;

[JobMasterIocRegistration]
internal static class NatsJetStreamIocRegistration
{
    public static string RepositoryType => NatsJetStreamConstants.RepositoryTypeId;
    
    public static void RegisterForAgent(ClusterIocRegistration registration, string clusterId)
    {
        registration.AddFingerprintResolver<NatsJetStreamAgentRawFingerprintResolver>(RepositoryType);

        // Wire the generic dispatcher to use NatsJetStream raw repositories
        registration.AddRepositoryDispatcher<NatsJetStreamRawMessagesDispatcherRepository, NatsJetStreamRawMessagesDispatcherRepository>(RepositoryType);
       
        // Bucket-aware runners for JetStream transport
        registration.AddBucketAwareRunner<IJobsExecutionRunner, NatsJetStreamJobsExecutionRunner>(RepositoryType);
        registration.AddBucketAwareRunner<ISavePendingJobsRunner, NatsJetStreamSavePendingJobsRunner>(RepositoryType);
        registration.AddBucketAwareRunner<IDrainSavePendingJobsRunner, NatsJetStreamDrainSavePendingJobsRunner>(RepositoryType);
        registration.AddBucketAwareRunner<IDrainProcessingJobsRunner, NatsJetStreamDrainProcessingRunner>(RepositoryType);
        registration.AddBucketAwareRunner<IDrainSavePendingRecurringScheduleRunner, NatsJetStreamDrainSavePendingRecurringScheduleRunner>(RepositoryType);
        registration.AddBucketAwareRunner<ISaveRecurringSchedulerRunner, NatsJetStreamSaveRecurringScheduleRunner>(RepositoryType);
    }
}
