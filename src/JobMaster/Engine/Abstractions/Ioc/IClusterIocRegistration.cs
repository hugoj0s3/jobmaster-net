using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using Microsoft.Extensions.DependencyInjection;
using JobMaster.Sdk.Repositories;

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

    /// <summary>
    /// Registers a master repository: <typeparamref name="TService"/> is one of the repository interfaces in
    /// <c>JobMaster.Sdk.Repositories</c>, which don't extend any engine interface.
    /// </summary>
    void AddMasterRepository<TService, TImplementation>()
        where TService : class
        where TImplementation : class, TService;
    
    void AddFingerprintResolver<TFingerprintResolver>(string repositoryTypeId)
        where TFingerprintResolver : class, IAgentRawFingerprintResolver;

    void AddRepositoryDispatcher<TSavePendingRepository, TProcessingRepository>(string repositoryTypeId)
        where TSavePendingRepository : class, IAgentRawMessagesDispatcherRepository
        where TProcessingRepository : class, IAgentRawMessagesDispatcherRepository;
}