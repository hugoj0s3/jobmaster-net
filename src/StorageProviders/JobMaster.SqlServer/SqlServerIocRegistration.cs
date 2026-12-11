using JobMaster.Engine;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Ioc.Setup;
using JobMaster.SqlBase.Connections;
using JobMaster.SqlServer.Agents;
using JobMaster.SqlServer.Exceptions;
using JobMaster.SqlServer.Master;
using Microsoft.Extensions.DependencyInjection;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.SqlServer;

[JobMasterIocRegistration]
internal static class SqlServerIocRegistration
{
    public static string RepositoryType => SqlServerRepositoryConstants.RepositoryTypeId;

    public static void RegisterForMaster(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IDbConnectionManager, SqlServerDbConnectionManager>(RepositoryType);
        registration.ClusterServices.AddSingleton<IDbConnectionManager>(provider => provider.GetRequiredKeyedService<IDbConnectionManager>(RepositoryType));

        registration.AddMasterRepository<IMasterGenericRecordRepository, SqlServerMasterGenericRecordRepository>();
        registration.AddMasterRepository<IMasterDistributedLockerRepository, SqlServerMasterDistributedLockerRepository>();
        registration.AddMasterRepository<IMasterJobsRepository, SqlServerMasterJobsRepository>();
        registration.AddMasterRepository<IMasterRecurringSchedulesRepository, SqlServerMasterRecurringSchedulesRepository>();
        registration.AddMasterRepository<IMasterLogsRepository, SqlServerMasterLogsRepository>();
        registration.ClusterServices.AddSingleton<IStorageExceptionClassifier, SqlServerStorageExceptionClassifier>();
    }

    public static void RegisterForAgent(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IDbConnectionManager, SqlServerDbConnectionManager>(RepositoryType);
        registration.AddFingerprintResolver<SqlServerAgentRawFingerprintResolver>(RepositoryType);
        registration.AddRepositoryDispatcher<SqlServerRawMessagesDispatcherRepository, SqlServerRawMessagesDispatcherRepository>(RepositoryType);
        registration.ClusterServices.AddSingleton<IStorageExceptionClassifier, SqlServerStorageExceptionClassifier>();
    }
}
