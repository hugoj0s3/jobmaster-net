using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Background;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Sdk;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk.Runners;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Engine.Ioc.Setup;

internal sealed class MasterProviderBuilder : IMasterProviderBuilder
{
    private readonly IClusterIocRegistration registration;
    private readonly string repositoryTypeId;

    public MasterProviderBuilder(IClusterIocRegistration registration, string repositoryTypeId)
    {
        this.registration = registration;
        this.repositoryTypeId = repositoryTypeId;
    }

    public string ClusterId => registration.ClusterId;
    public IServiceCollection Services => registration.ClusterServices;

    public void AddClusterRunner<TRunner, TImplementation>()
        where TRunner : class, IJobMasterRunner
        where TImplementation : class, TRunner
        => registration.AddClusterRunner<TRunner, TImplementation>();

    public void AddRunnersLoader<TImplementation>() where TImplementation : class, IRunnersLoader
        => registration.AddRunnersLoader<TImplementation>();

    public void AddMasterRepository<TService, TImplementation>()
        where TService : class
        where TImplementation : class, TService
        => registration.AddMasterRepository<TService, TImplementation>();

    public void SetThrottling(int maxBatchSize, OperationThrottlerSettingsTemplate throttler)
        => OperationThrottlerSettingsTemplateFactory.TryRegisterForMaster(repositoryTypeId, maxBatchSize, throttler);
}

internal sealed class AgentProviderBuilder : IAgentProviderBuilder
{
    private readonly IClusterIocRegistration registration;
    private readonly string repositoryTypeId;

    public AgentProviderBuilder(IClusterIocRegistration registration, string repositoryTypeId)
    {
        this.registration = registration;
        this.repositoryTypeId = repositoryTypeId;
    }

    public string ClusterId => registration.ClusterId;
    public IServiceCollection Services => registration.ClusterServices;

    public void AddClusterRunner<TRunner, TImplementation>()
        where TRunner : class, IJobMasterRunner
        where TImplementation : class, TRunner
        => registration.AddClusterRunner<TRunner, TImplementation>();

    public void AddRunnersLoader<TImplementation>() where TImplementation : class, IRunnersLoader
        => registration.AddRunnersLoader<TImplementation>();

    public void AddFingerprintResolver<TResolver>()
        where TResolver : class, IAgentRawFingerprintResolver
        => registration.AddFingerprintResolver<TResolver>(repositoryTypeId);

    public void AddRawMessagesDispatcher<TSavePendingRepository, TProcessingRepository>()
        where TSavePendingRepository : class, IAgentRawMessagesDispatcherRepository
        where TProcessingRepository : class, IAgentRawMessagesDispatcherRepository
        => registration.AddRepositoryDispatcher<TSavePendingRepository, TProcessingRepository>(repositoryTypeId);

    public void SetThrottling(int maxBatchSize, OperationThrottlerSettingsTemplate internalThrottler, OperationThrottlerSettingsTemplate schedulingThrottler)
        => OperationThrottlerSettingsTemplateFactory.TryRegisterForAgent(repositoryTypeId, maxBatchSize, internalThrottler, schedulingThrottler);

    public void UsePollingBucketRunners()
        => RunnerRegistrations.AddPollingBucketRunners(registration, repositoryTypeId);

    public void AddBucketRunner<TRunner, TImplementation>()
        where TRunner : class, IBucketRunner
        where TImplementation : class, TRunner
        => registration.AddBucketRunner<TRunner, TImplementation>(repositoryTypeId);
}
