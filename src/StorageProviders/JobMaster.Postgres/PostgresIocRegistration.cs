using JobMaster.Postgres.Agents;
using JobMaster.Postgres.Exceptions;
using JobMaster.Postgres.Master;
using JobMaster.SqlBase.Connections;
using JobMaster.Engine;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Ioc.Setup;
using Microsoft.Extensions.DependencyInjection;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.Postgres;

[JobMasterIocRegistration]
internal static class PostgresIocRegistration
{
    public static string RepositoryType => PostgresRepositoryConstants.RepositoryTypeId;
    
    public static void RegisterForMaster(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IDbConnectionManager, PostgresDbConnectionManager>(RepositoryType);
        registration.ClusterServices.AddSingleton<IDbConnectionManager>(provider => provider.GetRequiredKeyedService<IDbConnectionManager>(RepositoryType));
        registration.AddMasterRepository<IMasterGenericRecordRepository, PostgresMasterGenericRecordRepository>();
        registration.AddMasterRepository<IMasterDistributedLockerRepository, PostgresMasterDistributedLockerRepository>();
        registration.AddMasterRepository<IMasterJobsRepository, PostgresMasterJobsRepository>();
        registration.AddMasterRepository<IMasterRecurringSchedulesRepository, PostgresMasterRecurringSchedulesRepository>();
        registration.AddMasterRepository<IMasterLogsRepository, PostgresMasterLogsRepository>();
        registration.ClusterServices.AddSingleton<IStorageExceptionClassifier, PostgresStorageExceptionClassifier>();
    }
    
    public static void RegisterForAgent(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IDbConnectionManager, PostgresDbConnectionManager>(RepositoryType);
        registration.AddFingerprintResolver<PostgresAgentRawFingerprintResolver>(RepositoryType);
        registration.AddRepositoryDispatcher<PostgresRawMessagesDispatcherRepository, PostgresRawMessagesDispatcherRepository>(PostgresRepositoryConstants.RepositoryTypeId);
        registration.ClusterServices.AddSingleton<IStorageExceptionClassifier, PostgresStorageExceptionClassifier>();
    }
}
