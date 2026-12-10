using JobMaster.MySql.Agents;
using JobMaster.MySql.Exceptions;
using JobMaster.MySql.Master;
using JobMaster.SqlBase.Connections;
using JobMaster.Engine;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Repositories.Master;
using JobMaster.Engine.Ioc.Setup;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.MySql;

[JobMasterIocRegistration]
internal static class MySqlIocRegistration
{
    public static string RepositoryType => MySqlRepositoryConstants.RepositoryTypeId;

    public static void RegisterForMaster(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IDbConnectionManager, MySqlDbConnectionManager>(RepositoryType);
        registration.ClusterServices.AddSingleton<IDbConnectionManager>(provider => provider.GetRequiredKeyedService<IDbConnectionManager>(RepositoryType));
        
        registration.AddJobMasterComponent<IMasterGenericRecordRepository, MySqlMasterGenericRecordRepository>();
        registration.AddJobMasterComponent<IMasterDistributedLockerRepository, MySqlMasterDistributedLockerRepository>();
        registration.AddJobMasterComponent<IMasterJobsRepository, MySqlMasterJobsRepository>();
        registration.AddJobMasterComponent<IMasterRecurringSchedulesRepository, MySqlMasterRecurringSchedulesRepository>();
        registration.AddJobMasterComponent<IMasterLogsRepository, MySqlMasterLogsRepository>();
        registration.ClusterServices.AddSingleton<IKnownExceptionIdentifierStrategy, MySqlKnownExceptionIdentifierStrategy>();
    }

    public static void RegisterForAgent(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IDbConnectionManager, MySqlDbConnectionManager>(RepositoryType);
        registration.AddFingerprintResolver<MySqlAgentRawFingerprintResolver>(RepositoryType);
        registration.AddRepositoryDispatcher<MySqlRawMessagesDispatcherRepository, MySqlRawMessagesDispatcherRepository>(RepositoryType);
        registration.ClusterServices.AddSingleton<IKnownExceptionIdentifierStrategy, MySqlKnownExceptionIdentifierStrategy>();
    }
}
