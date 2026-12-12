using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Ioc.Definitions;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Background;
using JobMaster.Engine.Ioc;
using JobMaster.Engine.Utils;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using JobMaster.Engine.Scheduling;
using JobMaster.Sdk.Repositories;

namespace JobMaster.Engine;

internal class ClusterIocRegistration : IClusterIocRegistration
{
    private readonly IServiceCollection mainServices;
    public string ClusterId { get; }
    public IServiceCollection ClusterServices { get; }
    
    public ClusterIocRegistration(string clusterId, IServiceCollection mainServices)
    {
        this.ClusterId = clusterId;

        ClusterServices = new ServiceCollection();
        this.mainServices = mainServices;
        
        ClusterServices.AddSingleton<JobMasterClusterConnectionConfig>(sp => JobMasterClusterConnectionConfig.Get(ClusterId, includeNotReady: true));
        ClusterServices.AddSingleton<IClusterConnectionConfig>(sp => sp.GetRequiredService<JobMasterClusterConnectionConfig>());
    }
    
    public IJobMasterClusterAwareComponentFactory BuildFactory()
    {
        ValidateTransientAgentRegistrations();

        var serviceProvider = ClusterServices.BuildServiceProvider();
            
        var clusterComponentFactory = new JobMasterClusterAwareComponentFactory(ClusterId, serviceProvider);
        
        mainServices.AddKeyedSingleton<IJobMasterClusterAwareComponentFactory>(ClusterServiceKeys.GetClusterServiceProviderKey(ClusterId), clusterComponentFactory);
        mainServices.AddSingleton<IJobMasterScheduler>(JobMasterScheduler.Instance);
        mainServices.AddSingleton<IJobMasterSchedulerAdvanced>(JobMasterScheduler.Instance.Advanced);
        // By factory, not instance: the container disposes only what it created, and disposing the runtime stops the
        // workers. Once, whatever the number of clusters.
        mainServices.TryAddSingleton<IJobMasterRuntime>(_ => JobMasterRuntimeSingleton.Instance);
        return clusterComponentFactory;
    }
    
    public void AddJobMasterComponent<TService, TImplementation>() 
        where TService : class, IJobMasterClusterAwareComponent
        where TImplementation : class, TService
    {
        ClusterServices.AddSingleton<TService, TImplementation>();
    }
    
    public void AddJobMasterComponent<TService>(TService instance) 
        where TService : class, IJobMasterClusterAwareComponent
    {
        ClusterServices.AddSingleton(instance);
    }
    
    public void AddJobMasterComponent<TService>(Func<IServiceProvider, TService> factory) 
        where TService : class, IJobMasterClusterAwareComponent
    {
        ClusterServices.AddSingleton(factory);
    }

    public void AddMasterRepository<TService, TImplementation>()
        where TService : class
        where TImplementation : class, TService
    {
        ClusterServices.AddSingleton<TService, TImplementation>();
    }
    
    public void AddFingerprintResolver<TFingerprintResolver>(string repositoryTypeId) 
        where TFingerprintResolver : class, IAgentRawFingerprintResolver
    {
        RepoTypeAndFingerprintUtil.ValidateSingleRepoTypeId(repositoryTypeId);

        ClusterServices.AddKeyedTransient<IAgentRawFingerprintResolver, TFingerprintResolver>(ClusterServiceKeys.GetFingerprintResolverKey(repositoryTypeId));
    }
    
    public void AddRepositoryDispatcher<TSavePendingRepository, TProcessingRepository>(string repositoryTypeId)
        where TSavePendingRepository : class, IAgentRawMessagesDispatcherRepository
        where TProcessingRepository : class, IAgentRawMessagesDispatcherRepository
    {
        RepoTypeAndFingerprintUtil.ValidateSingleRepoTypeId(repositoryTypeId);

        ClusterServices.AddKeyedTransient<IAgentRawMessagesDispatcherRepository, TSavePendingRepository>(
            ClusterServiceKeys.GetAgentRawJobsDispatcherSavingKey(repositoryTypeId));
        ClusterServices.AddKeyedTransient<IAgentRawMessagesDispatcherRepository, TProcessingRepository>(
            ClusterServiceKeys.GetAgentRawJobsDispatcherProcessingKey(repositoryTypeId));
        
        ClusterServices.AddTransient<TSavePendingRepository>();
        ClusterServices.AddTransient<TProcessingRepository>();
    }
    
    /// <summary>
    /// Registers a BucketAwareRunner (like IDrainJobsRunner) using the Factory Delegate pattern.
    /// This allows injecting the 'JobMasterBackgroundAgentWorker' at runtime while resolving other dependencies from DI.
    /// </summary>
    public void AddBucketAwareRunner<TRunner, TImplementation>(string repositoryTypeId)
        where TRunner : class, IBucketAwareRunner
        where TImplementation : class, TRunner
    {
        RepoTypeAndFingerprintUtil.ValidateSingleRepoTypeId(repositoryTypeId);

        // We register a Func<Worker, TRunner> keyed by the repo type ID.
        // When resolved, this func uses ActivatorUtilities to create the TImplementation,
        // injecting the 'worker' passed at runtime and resolving everything else (Loggers, Configs, Repos) from the container.
        ClusterServices.AddKeyedTransient<Func<JobMasterBackgroundAgentWorker, TRunner>>(
            ClusterServiceKeys.GetAgentJobsDispatcherKey(repositoryTypeId),
            (sp, key) => (worker) => ActivatorUtilities.CreateInstance<TImplementation>(sp, worker)
        );

        // Also register the interface-based delegate signature since callers request Func<IJobMasterBackgroundAgentWorker, TRunner>
        ClusterServices.AddKeyedTransient<Func<IJobMasterBackgroundAgentWorker, TRunner>>(
            ClusterServiceKeys.GetAgentJobsDispatcherKey(repositoryTypeId),
            (sp, key) => (worker) => ActivatorUtilities.CreateInstance<TImplementation>(sp, worker)
        );
    }

    private void ValidateTransientAgentRegistrations()
    {
        foreach (var descriptor in ClusterServices)
        {
            var serviceType = descriptor.ServiceType;
            var implType = descriptor.IsKeyedService ? descriptor.KeyedImplementationType : descriptor.ImplementationType;

            if (IsAgentTransientRequiredType(serviceType) || (implType != null && IsAgentTransientRequiredType(implType)))
            {
                if (descriptor.Lifetime != ServiceLifetime.Transient)
                {
                    throw new InvalidOperationException(
                        $"Agent service '{serviceType.FullName}' (implementation '{implType?.FullName}') must be registered as Transient, but was registered as {descriptor.Lifetime}.");
                }
            }
        }
    }

    private static bool IsAgentTransientRequiredType(Type type)
    {
        return typeof(IAgentJobsDispatcherRepository).IsAssignableFrom(type) ||
               typeof(IAgentRawMessagesDispatcherRepository).IsAssignableFrom(type) ||
               typeof(IAgentFingerprintResolver).IsAssignableFrom(type) ||
               typeof(IAgentRawFingerprintResolver).IsAssignableFrom(type);
    }
}
