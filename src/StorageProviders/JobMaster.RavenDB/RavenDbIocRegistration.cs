using JobMaster.RavenDB.Agents;
using JobMaster.RavenDB.Connections;
using JobMaster.RavenDB.Master;
using JobMaster.Engine;
using JobMaster.Engine.Ioc.Setup;
using Microsoft.Extensions.DependencyInjection;
using JobMaster.Sdk.Repositories;

namespace JobMaster.RavenDB;

[JobMasterIocRegistration]
internal static class RavenDbIocRegistration
{
    public static string RepositoryType => RavenDbRepositoryConstants.RepositoryTypeId;

    public static void RegisterForMaster(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IRavenDbDocumentStoreManager, RavenDbDocumentStoreManager>(RepositoryType);
        registration.ClusterServices.AddSingleton<IRavenDbDocumentStoreManager>(sp => sp.GetRequiredKeyedService<IRavenDbDocumentStoreManager>(RepositoryType));
        registration.AddMasterRepository<IMasterDistributedLockerRepository, RavenDbMasterDistributedLockerRepository>();
        registration.AddMasterRepository<IMasterGenericRecordRepository, RavenDbMasterGenericRecordRepository>();
        registration.AddMasterRepository<IMasterLogsRepository, RavenDbMasterLogsRepository>();
        registration.AddMasterRepository<IMasterJobsRepository, RavenDbMasterJobsRepository>();
        registration.AddMasterRepository<IMasterRecurringSchedulesRepository, RavenDbMasterRecurringSchedulesRepository>();
    }

    public static void RegisterForAgent(ClusterIocRegistration registration, string clusterId)
    {
        registration.ClusterServices.AddKeyedSingleton<IRavenDbDocumentStoreManager, RavenDbDocumentStoreManager>(RepositoryType);
        registration.ClusterServices.AddSingleton<IRavenDbDocumentStoreManager>(sp => sp.GetRequiredKeyedService<IRavenDbDocumentStoreManager>(RepositoryType));
        registration.AddFingerprintResolver<RavenDbAgentRawFingerprintResolver>(RepositoryType);
        registration.AddRepositoryDispatcher<RavenDbRawMessagesDispatcherRepository, RavenDbRawMessagesDispatcherRepository>(RepositoryType);
    }
}
