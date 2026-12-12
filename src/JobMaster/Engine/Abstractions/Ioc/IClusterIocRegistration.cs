using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using Microsoft.Extensions.DependencyInjection;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk.Runners;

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

    /// <summary>
    /// Registers the implementation of a cluster runner role, or of a bucket role tied to no repo type. Created per
    /// start, with the worker as a constructor argument. The last registration wins.
    /// </summary>
    void AddClusterRunner<TRunner, TImplementation>()
        where TRunner : class, IJobMasterRunner
        where TImplementation : class, TRunner;

    /// <summary>
    /// Registers the implementation of a bucket runner role for buckets whose agent connection uses
    /// <paramref name="repoType"/> (the transport or execution side, see <see cref="ITransportBucketRunner"/> and
    /// <see cref="IExecutionBucketRunner"/>). Created per bucket. The last registration wins.
    /// </summary>
    void AddBucketRunner<TRunner, TImplementation>(string repoType)
        where TRunner : class, IBucketRunner
        where TImplementation : class, TRunner;

    /// <summary>
    /// Adds a runners loader. Every loader runs when a worker starts, in registration order; adding the same
    /// type again does nothing.
    /// </summary>
    void AddRunnersLoader<TImplementation>() where TImplementation : class, IRunnersLoader;
}