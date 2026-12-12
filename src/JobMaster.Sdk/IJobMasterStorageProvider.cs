using JobMaster.Sdk.Repositories;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Sdk;

/// <summary>
/// A storage provider. The engine finds implementations in loaded assemblies, creates them with their
/// parameterless constructor, and calls them for each cluster that uses <see cref="RepoType"/>.
/// </summary>
public interface IJobMasterStorageProvider
{
    /// <summary>The repository type id apps configure, such as <c>Postgres</c>.</summary>
    string RepoType { get; }

    /// <summary>Registers what a cluster needs when its master storage uses this provider.</summary>
    void RegisterMaster(IMasterProviderBuilder builder);

    /// <summary>Registers what a cluster needs when one of its agent connections uses this provider.</summary>
    void RegisterAgent(IAgentProviderBuilder builder);
}

public interface IProviderBuilder
{
    string ClusterId { get; }

    /// <summary>The cluster's own container, for the provider's services such as a connection manager.</summary>
    IServiceCollection Services { get; }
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
}
