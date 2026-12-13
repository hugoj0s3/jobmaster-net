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
using JobMaster.Sdk.Runners;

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
    
    public void AddClusterRunner<TRunner, TImplementation>()
        where TRunner : class, IJobMasterRunner
        where TImplementation : class, TRunner
    {
        // A Func, not the runner: the worker is a constructor argument only known when the runner starts.
        ClusterServices.AddTransient<Func<IJobMasterBackgroundAgentWorker, TRunner>>(
            sp => worker => ActivatorUtilities.CreateInstance<TImplementation>(sp, worker));
    }

    public void AddBucketRunner<TRunner, TImplementation>(string repoType)
        where TRunner : class, IBucketRunner
        where TImplementation : class, TRunner
    {
        RepoTypeAndFingerprintUtil.ValidateSingleRepoTypeId(repoType);

        ClusterServices.AddKeyedTransient<Func<IJobMasterBackgroundAgentWorker, TRunner>>(
            ClusterServiceKeys.GetBucketRunnerKey(repoType),
            (sp, _) => worker => ActivatorUtilities.CreateInstance<TImplementation>(sp, worker));
    }

    public void AddRunnersLoader<TImplementation>() where TImplementation : class, IRunnersLoader
    {
        ClusterServices.TryAddEnumerable(ServiceDescriptor.Transient<IRunnersLoader, TImplementation>());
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
