using JobMaster.Postgres.Agents;
using JobMaster.Postgres.Exceptions;
using JobMaster.Postgres.Master;
using JobMaster.Sdk;
using JobMaster.Sdk.Repositories;
using JobMaster.SqlBase;
using JobMaster.SqlBase.Connections;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Postgres;

internal sealed class PostgresStorageProvider : IMasterStorageProvider, IAgentStorageProvider
{
    public string RepoType => PostgresRepositoryConstants.RepoType;

    public void RegisterMaster(IMasterProviderBuilder builder)
    {
        builder.Services.AddKeyedSingleton<IDbConnectionManager, PostgresDbConnectionManager>(RepoType);
        builder.Services.AddSingleton<IDbConnectionManager>(provider => provider.GetRequiredKeyedService<IDbConnectionManager>(RepoType));

        builder.AddMasterRepository<IMasterGenericRecordRepository, PostgresMasterGenericRecordRepository>();
        builder.AddMasterRepository<IMasterDistributedLockerRepository, PostgresMasterDistributedLockerRepository>();
        builder.AddMasterRepository<IMasterJobsRepository, PostgresMasterJobsRepository>();
        builder.AddMasterRepository<IMasterRecurringSchedulesRepository, PostgresMasterRecurringSchedulesRepository>();
        builder.AddMasterRepository<IMasterLogsRepository, PostgresMasterLogsRepository>();
        builder.AddMasterRepository<IMasterClockRepository, PostgresMasterClockRepository>();
        builder.Services.AddSingleton<IStorageExceptionClassifier, PostgresStorageExceptionClassifier>();

        builder.SetThrottling(maxBatchSize: SqlRepositoryConstants.MaxBatchSize, throttler: new OperationThrottlerSettingsTemplate(3, 1000));
    }

    public void RegisterAgent(IAgentProviderBuilder builder)
    {
        builder.Services.AddKeyedSingleton<IDbConnectionManager, PostgresDbConnectionManager>(RepoType);
        builder.AddFingerprintResolver<PostgresAgentRawFingerprintResolver>();
        builder.AddRawMessagesDispatcher<PostgresRawMessagesDispatcherRepository, PostgresRawMessagesDispatcherRepository>();
        builder.UsePollingBucketRunners();
        builder.Services.AddSingleton<IStorageExceptionClassifier, PostgresStorageExceptionClassifier>();

        builder.SetThrottling(
            maxBatchSize: SqlRepositoryConstants.MaxBatchSize,
            internalThrottler: new OperationThrottlerSettingsTemplate(3, 1000),
            schedulingThrottler: new OperationThrottlerSettingsTemplate(10, 750));
    }
}
