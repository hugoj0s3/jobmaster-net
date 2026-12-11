using JobMaster.MySql.Agents;
using JobMaster.MySql.Exceptions;
using JobMaster.MySql.Master;
using JobMaster.SqlBase.Connections;
using JobMaster.Engine;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Ioc.Setup;
using Microsoft.Extensions.DependencyInjection;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;

namespace JobMaster.MySql;

[JobMasterIocRegistration]
internal static class MySqlIocRegistration
{
    public static string RepositoryType => MySqlRepositoryConstants.RepositoryTypeId;

    public static void RegisterForMaster(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IDbConnectionManager, MySqlDbConnectionManager>(RepositoryType);
        registration.ClusterServices.AddSingleton<IDbConnectionManager>(provider => provider.GetRequiredKeyedService<IDbConnectionManager>(RepositoryType));
        
        registration.AddMasterRepository<IMasterGenericRecordRepository, MySqlMasterGenericRecordRepository>();
        registration.AddMasterRepository<IMasterDistributedLockerRepository, MySqlMasterDistributedLockerRepository>();
        registration.AddMasterRepository<IMasterJobsRepository, MySqlMasterJobsRepository>();
        registration.AddMasterRepository<IMasterRecurringSchedulesRepository, MySqlMasterRecurringSchedulesRepository>();
        registration.AddMasterRepository<IMasterLogsRepository, MySqlMasterLogsRepository>();
        registration.ClusterServices.AddSingleton<IStorageExceptionClassifier, MySqlStorageExceptionClassifier>();
    }

    public static void RegisterForAgent(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IDbConnectionManager, MySqlDbConnectionManager>(RepositoryType);
        registration.AddFingerprintResolver<MySqlAgentRawFingerprintResolver>(RepositoryType);
        registration.AddRepositoryDispatcher<MySqlRawMessagesDispatcherRepository, MySqlRawMessagesDispatcherRepository>(RepositoryType);
        registration.ClusterServices.AddSingleton<IStorageExceptionClassifier, MySqlStorageExceptionClassifier>();
    }
}
