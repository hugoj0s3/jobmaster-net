using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Repositories.Agent;

namespace JobMaster.Engine.Abstractions.Ioc;

internal interface IJobMasterClusterAwareComponentFactory
{
    string ClusterId { get; }
    IServiceProvider ClusterServiceProvider { get; }
    TComponent GetComponent<TComponent>() 
        where TComponent : class, IJobMasterClusterAwareComponent;
    TService GetService<TService>()
        where TService : class, IJobMasterClusterAwareService;
    
    TMasterRepo GetMasterRepository<TMasterRepo>()
        where TMasterRepo : class;
    
    IAgentJobsDispatcherRepository GetRepositoryDispatcher(string agentRepoTypeId);

    IAgentFingerprintResolver GetFingerprintResolver(string agentRepoTypeId);

    /// <summary>Creates the cluster runner registered for <typeparamref name="TRunner"/>.</summary>
    TRunner CreateRunner<TRunner>(IJobMasterBackgroundAgentWorker backgroundWorker)
        where TRunner : class, JobMaster.Sdk.Runners.IJobMasterRunner;

    /// <summary>Creates the bucket runner registered for <typeparamref name="TRunner"/> under <paramref name="repoType"/>.</summary>
    TRunner CreateBucketRunner<TRunner>(string repoType, IJobMasterBackgroundAgentWorker backgroundWorker)
        where TRunner : class, JobMaster.Sdk.Runners.IBucketRunner;

    bool HasBucketRunner(Type runnerRole, string repoType);

    /// <summary>The registered runners loaders, in registration order.</summary>
    IEnumerable<JobMaster.Sdk.Runners.IRunnersLoader> GetRunnersLoaders();
}
