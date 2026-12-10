using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Ioc.Markups;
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
        where TMasterRepo : class, IJobMasterClusterAwareMasterRepository;
    
    IAgentJobsDispatcherRepository GetRepositoryDispatcher(string agentRepoTypeId);

    IAgentFingerprintResolver GetFingerprintResolver(string agentRepoTypeId);

    public TBucketAwareRunner GetBucketAwareRunner<TBucketAwareRunner>(
        string agentRepoTypeId,
        IJobMasterBackgroundAgentWorker backgroundWorker)
        where TBucketAwareRunner : class, IBucketAwareRunner;
}
