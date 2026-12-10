using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Engine.Abstractions.Ioc;

internal interface IClusterIocRegistration
{
    string ClusterId { get; }
    IJobMasterClusterAwareComponentFactory BuildFactory();
    
    IServiceCollection ClusterServices { get; }
    
    void AddJobMasterComponent<TService, TImplementation>() 
        where TService : class, IJobMasterClusterAwareComponent
        where TImplementation : class, TService;
    
    void AddJobMasterComponent<TService>(TService instance) 
        where TService : class, IJobMasterClusterAwareComponent;
    
    void AddJobMasterComponent<TService>(Func<IServiceProvider, TService> factory) 
        where TService : class, IJobMasterClusterAwareComponent;
    
    void AddRepositoryDispatcher<TSavePendingRepository, TProcessingRepository>(string repositoryTypeId)
        where TSavePendingRepository : class, IAgentRawMessagesDispatcherRepository
        where TProcessingRepository : class, IAgentRawMessagesDispatcherRepository;
}