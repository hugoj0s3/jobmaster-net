using JobMaster.Postgres.Agents;
using JobMaster.Postgres.Exceptions;
using JobMaster.Postgres.Master;
using JobMaster.SqlBase.Connections;
using JobMaster.Engine;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Repositories.Master;
using JobMaster.Engine.Ioc.Setup;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Postgres;

[JobMasterIocRegistration]
internal static class PostgresIocRegistration
{
    public static string RepositoryType => PostgresRepositoryConstants.RepositoryTypeId;
    
    public static void RegisterForMaster(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IDbConnectionManager, PostgresDbConnectionManager>(RepositoryType);
        registration.ClusterServices.AddSingleton<IDbConnectionManager>(provider => provider.GetRequiredKeyedService<IDbConnectionManager>(RepositoryType));
        registration.AddJobMasterComponent<IMasterGenericRecordRepository, PostgresMasterGenericRecordRepository>();
        registration.AddJobMasterComponent<IMasterDistributedLockerRepository, PostgresMasterDistributedLockerRepository>();
        registration.AddJobMasterComponent<IMasterJobsRepository, PostgresMasterJobsRepository>();
        registration.AddJobMasterComponent<IMasterRecurringSchedulesRepository, PostgresMasterRecurringSchedulesRepository>();
        registration.AddJobMasterComponent<IMasterLogsRepository, PostgresMasterLogsRepository>();
        registration.ClusterServices.AddSingleton<IKnownExceptionIdentifierStrategy, PostgresKnownExceptionIdentifierStrategy>();
    }
    
    public static void RegisterForAgent(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IDbConnectionManager, PostgresDbConnectionManager>(RepositoryType);
        registration.AddFingerprintResolver<PostgresAgentRawFingerprintResolver>(RepositoryType);
        registration.AddRepositoryDispatcher<PostgresRawMessagesDispatcherRepository, PostgresRawMessagesDispatcherRepository>(PostgresRepositoryConstants.RepositoryTypeId);
        registration.ClusterServices.AddSingleton<IKnownExceptionIdentifierStrategy, PostgresKnownExceptionIdentifierStrategy>();
    }
}
