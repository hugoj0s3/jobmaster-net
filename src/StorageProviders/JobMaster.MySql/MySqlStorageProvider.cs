using JobMaster.MySql.Agents;
using JobMaster.MySql.Exceptions;
using JobMaster.MySql.Master;
using JobMaster.Sdk;
using JobMaster.Sdk.Repositories;
using JobMaster.SqlBase;
using JobMaster.SqlBase.Connections;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.MySql;

internal sealed class MySqlStorageProvider : IMasterStorageProvider, IAgentStorageProvider
{
    public string RepoType => MySqlRepositoryConstants.RepoType;

    public void RegisterMaster(IMasterProviderBuilder builder)
    {
        builder.Services.AddKeyedSingleton<IDbConnectionManager, MySqlDbConnectionManager>(RepoType);
        builder.Services.AddSingleton<IDbConnectionManager>(provider => provider.GetRequiredKeyedService<IDbConnectionManager>(RepoType));

        builder.AddMasterRepository<IMasterGenericRecordRepository, MySqlMasterGenericRecordRepository>();
        builder.AddMasterRepository<IMasterDistributedLockerRepository, MySqlMasterDistributedLockerRepository>();
        builder.AddMasterRepository<IMasterJobsRepository, MySqlMasterJobsRepository>();
        builder.AddMasterRepository<IMasterRecurringSchedulesRepository, MySqlMasterRecurringSchedulesRepository>();
        builder.AddMasterRepository<IMasterLogsRepository, MySqlMasterLogsRepository>();
        builder.AddMasterRepository<IMasterClockRepository, MySqlMasterClockRepository>();
        builder.Services.AddSingleton<IStorageExceptionClassifier, MySqlStorageExceptionClassifier>();

        builder.SetThrottling(maxBatchSize: SqlRepositoryConstants.MaxBatchSize, throttler: new OperationThrottlerSettingsTemplate(3, 2000));
    }

    public void RegisterAgent(IAgentProviderBuilder builder)
    {
        builder.Services.AddKeyedSingleton<IDbConnectionManager, MySqlDbConnectionManager>(RepoType);
        builder.AddFingerprintResolver<MySqlAgentRawFingerprintResolver>();
        builder.AddRawMessagesDispatcher<MySqlRawMessagesDispatcherRepository, MySqlRawMessagesDispatcherRepository>();
        builder.UsePollingBucketRunners();
        builder.Services.AddSingleton<IStorageExceptionClassifier, MySqlStorageExceptionClassifier>();

        builder.SetThrottling(
            maxBatchSize: SqlRepositoryConstants.MaxBatchSize,
            internalThrottler: new OperationThrottlerSettingsTemplate(3, 2000),
            schedulingThrottler: new OperationThrottlerSettingsTemplate(10, 750));
    }
}
