using JobMaster.RavenDB.Agents;
using JobMaster.RavenDB.Connections;
using JobMaster.RavenDB.Exceptions;
using JobMaster.RavenDB.Master;
using JobMaster.Sdk;
using JobMaster.Sdk.Repositories;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.RavenDB;

internal sealed class RavenDbStorageProvider : IMasterStorageProvider, IAgentStorageProvider
{
    public string RepoType => RavenDbRepositoryConstants.RepoType;

    public void RegisterMaster(IMasterProviderBuilder builder)
    {
        builder.Services.AddKeyedSingleton<IRavenDbDocumentStoreManager, RavenDbDocumentStoreManager>(RepoType);
        builder.Services.AddSingleton<IRavenDbDocumentStoreManager>(sp => sp.GetRequiredKeyedService<IRavenDbDocumentStoreManager>(RepoType));
        builder.AddMasterRepository<IMasterDistributedLockerRepository, RavenDbMasterDistributedLockerRepository>();
        builder.AddMasterRepository<IMasterGenericRecordRepository, RavenDbMasterGenericRecordRepository>();
        builder.AddMasterRepository<IMasterLogsRepository, RavenDbMasterLogsRepository>();
        builder.AddMasterRepository<IMasterJobsRepository, RavenDbMasterJobsRepository>();
        builder.AddMasterRepository<IMasterRecurringSchedulesRepository, RavenDbMasterRecurringSchedulesRepository>();
        builder.AddMasterRepository<IMasterClockRepository, RavenDbMasterClockRepository>();
        builder.Services.AddSingleton<IStorageExceptionClassifier, RavenDbStorageExceptionClassifier>();

        builder.SetThrottling(maxBatchSize: RavenDbRepositoryConstants.MaxBatchSize, throttler: new OperationThrottlerSettingsTemplate(5, 5000));
    }

    public void RegisterAgent(IAgentProviderBuilder builder)
    {
        builder.Services.AddKeyedSingleton<IRavenDbDocumentStoreManager, RavenDbDocumentStoreManager>(RepoType);
        builder.Services.AddSingleton<IRavenDbDocumentStoreManager>(sp => sp.GetRequiredKeyedService<IRavenDbDocumentStoreManager>(RepoType));
        builder.AddFingerprintResolver<RavenDbAgentRawFingerprintResolver>();
        builder.AddRawMessagesDispatcher<RavenDbRawMessagesDispatcherRepository, RavenDbRawMessagesDispatcherRepository>();
        builder.UsePollingBucketRunners();
        builder.Services.AddSingleton<IStorageExceptionClassifier, RavenDbStorageExceptionClassifier>();

        builder.SetThrottling(
            maxBatchSize: RavenDbRepositoryConstants.MaxBatchSize,
            internalThrottler: new OperationThrottlerSettingsTemplate(5, 2500),
            schedulingThrottler: new OperationThrottlerSettingsTemplate(200, 2500));
    }
}
