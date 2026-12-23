using JobMaster.SqlServer.Agents;
using JobMaster.SqlServer.Exceptions;
using JobMaster.SqlServer.Master;
using JobMaster.Sdk;
using JobMaster.Sdk.Repositories;
using JobMaster.SqlBase;
using JobMaster.SqlBase.Connections;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.SqlServer;

internal sealed class SqlServerStorageProvider : IMasterStorageProvider, IAgentStorageProvider
{
    public string RepoType => SqlServerRepositoryConstants.RepoType;

    public void RegisterMaster(IMasterProviderBuilder builder)
    {
        builder.Services.AddKeyedSingleton<IDbConnectionManager, SqlServerDbConnectionManager>(RepoType);
        builder.Services.AddSingleton<IDbConnectionManager>(provider => provider.GetRequiredKeyedService<IDbConnectionManager>(RepoType));

        builder.AddMasterRepository<IMasterGenericRecordRepository, SqlServerMasterGenericRecordRepository>();
        builder.AddMasterRepository<IMasterDistributedLockerRepository, SqlServerMasterDistributedLockerRepository>();
        builder.AddMasterRepository<IMasterJobsRepository, SqlServerMasterJobsRepository>();
        builder.AddMasterRepository<IMasterRecurringSchedulesRepository, SqlServerMasterRecurringSchedulesRepository>();
        builder.AddMasterRepository<IMasterLogsRepository, SqlServerMasterLogsRepository>();
        builder.AddMasterRepository<IMasterClockRepository, SqlServerMasterClockRepository>();
        builder.Services.AddSingleton<IStorageExceptionClassifier, SqlServerStorageExceptionClassifier>();

        builder.SetThrottling(maxBatchSize: SqlRepositoryConstants.MaxBatchSize, throttler: new OperationThrottlerSettingsTemplate(5, 5000));
    }

    public void RegisterAgent(IAgentProviderBuilder builder)
    {
        builder.Services.AddKeyedSingleton<IDbConnectionManager, SqlServerDbConnectionManager>(RepoType);
        builder.AddFingerprintResolver<SqlServerAgentRawFingerprintResolver>();
        builder.AddRawMessagesDispatcher<SqlServerRawMessagesDispatcherRepository, SqlServerRawMessagesDispatcherRepository>();
        builder.UsePollingBucketRunners();
        builder.Services.AddSingleton<IStorageExceptionClassifier, SqlServerStorageExceptionClassifier>();

        builder.SetThrottling(
            maxBatchSize: SqlRepositoryConstants.MaxBatchSize,
            internalThrottler: new OperationThrottlerSettingsTemplate(5, 2500),
            schedulingThrottler: new OperationThrottlerSettingsTemplate(25, 1000));
    }
}
