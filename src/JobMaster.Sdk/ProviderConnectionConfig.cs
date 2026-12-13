using JobMaster.Sdk.Models;
namespace JobMaster.Sdk;

/// <summary>Where a provider stores data: its repository type, connection string and provider options.</summary>
public interface IProviderConnectionConfig
{
    string RepoType { get; }
    string ConnectionString { get; }

    /// <summary>Provider options, such as a table prefix; each provider uses its own <see cref="JobMasterNamespaceUniqueKey"/>.</summary>
    JobMasterConfigDictionary AdditionalConnConfig { get; }
}

/// <summary>A cluster's master storage.</summary>
public interface IClusterConnectionConfig : IProviderConnectionConfig
{
    string ClusterId { get; }

    /// <summary>
    /// The cluster's agent connection with the given id or name.
    /// Throws <see cref="KeyNotFoundException"/> when the cluster has no such connection.
    /// </summary>
    IAgentConnectionConfig GetAgentConnectionConfig(string idOrName);

    /// <summary>Whether jobs of <paramref name="priority"/> are disabled on the cluster.</summary>
    bool IsPriorityDisabled(JobRecordPriority priority);
}

/// <summary>
/// An agent connection: one provider for both sides, or a hybrid with one provider moving messages (transport) and
/// another running jobs (execution).
/// </summary>
public interface IAgentConnectionConfig
{
    string Id { get; }
    string ClusterId { get; }
    string Name { get; }

    /// <summary>The provider's repo type, or both repo types in the hybrid form for a hybrid connection.</summary>
    string RepoType { get; }

    bool IsHybrid { get; }

    /// <summary>The provider that moves messages. The same instance as <see cref="ExecutionConfig"/> unless hybrid.</summary>
    IProviderConnectionConfig TransportConfig { get; }

    /// <summary>The provider that runs jobs. The same instance as <see cref="TransportConfig"/> unless hybrid.</summary>
    IProviderConnectionConfig ExecutionConfig { get; }
}
