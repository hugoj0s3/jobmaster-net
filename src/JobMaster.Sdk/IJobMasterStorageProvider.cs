using JobMaster.Sdk.Repositories;
using JobMaster.Sdk.Runners;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Sdk;

/// <summary>
/// A storage provider. Implement <see cref="IMasterStorageProvider"/>, <see cref="IAgentStorageProvider"/>, or both
/// on one class. The engine finds implementations in loaded assemblies, creates them with their parameterless
/// constructor, and calls them for each cluster that uses <see cref="RepoType"/>.
/// </summary>
public interface IJobMasterStorageProvider
{
    /// <summary>The repository type id apps configure, such as <c>Postgres</c>.</summary>
    string RepoType { get; }
}

/// <summary>A provider that can be a cluster's master storage.</summary>
public interface IMasterStorageProvider : IJobMasterStorageProvider
{
    /// <summary>Registers what a cluster needs when its master storage uses this provider.</summary>
    void RegisterMaster(IMasterProviderBuilder builder);
}

/// <summary>A provider that agent connections can use, for the transport side, the execution side, or both.</summary>
public interface IAgentStorageProvider : IJobMasterStorageProvider
{
    /// <summary>Registers what a cluster needs when one of its agent connections uses this provider.</summary>
    void RegisterAgent(IAgentProviderBuilder builder);
}

public interface IProviderBuilder
{
    string ClusterId { get; }

    /// <summary>The cluster's own container, for the provider's services such as a connection manager.</summary>
    IServiceCollection Services { get; }

    /// <summary>
    /// Registers the implementation of a cluster runner role (an <see cref="IJobMasterRunner"/> such as <see cref="IAssignJobsToBucketsRunner"/>), replacing the engine's.
    /// The last registration wins.
    /// </summary>
    void AddClusterRunner<TRunner, TImplementation>()
        where TRunner : class, IJobMasterRunner
        where TImplementation : class, TRunner;

    /// <summary>
    /// Adds a runners loader. Loaders run when a worker starts, in registration order: the engine's first, then the
    /// providers', then the extensions'.
    /// </summary>
    void AddRunnersLoader<TImplementation>() where TImplementation : class, IRunnersLoader;
}

public interface IMasterProviderBuilder : IProviderBuilder
{
    /// <summary>Registers one of the repositories in <see cref="Repositories"/>.</summary>
    void AddMasterRepository<TService, TImplementation>()
        where TService : class
        where TImplementation : class, TService;

    /// <summary>Limits for the master storage calls: batch size and concurrency.</summary>
    void SetThrottling(int maxBatchSize, OperationThrottlerSettingsTemplate throttler);
}

public interface IAgentProviderBuilder : IProviderBuilder
{
    void AddFingerprintResolver<TResolver>()
        where TResolver : class, IAgentRawFingerprintResolver;

    /// <summary>Registers the repositories that save pending messages and process them; they may be the same type.</summary>
    void AddRawMessagesDispatcher<TSavePendingRepository, TProcessingRepository>()
        where TSavePendingRepository : class, IAgentRawMessagesDispatcherRepository
        where TProcessingRepository : class, IAgentRawMessagesDispatcherRepository;

    /// <summary>Limits for the agent storage calls: batch size, and concurrency for internal and scheduling calls.</summary>
    void SetThrottling(int maxBatchSize, OperationThrottlerSettingsTemplate internalThrottler, OperationThrottlerSettingsTemplate schedulingThrottler);

    /// <summary>
    /// Uses the engine's polling runners for this provider's buckets: they save and process messages by querying the
    /// repositories registered with <see cref="AddRawMessagesDispatcher{TSavePendingRepository, TProcessingRepository}"/>.
    /// </summary>
    void UsePollingBucketRunners();

    /// <summary>
    /// Registers the provider's own implementation of a bucket runner role, for buckets whose agent connection uses this
    /// provider on the role's side (see <see cref="ITransportBucketRunner"/> and <see cref="IExecutionBucketRunner"/>).
    /// </summary>
    void AddBucketRunner<TRunner, TImplementation>()
        where TRunner : class, IBucketRunner
        where TImplementation : class, TRunner;
}
