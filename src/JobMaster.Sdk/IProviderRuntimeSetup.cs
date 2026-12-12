namespace JobMaster.Sdk;

/// <summary>
/// Runs at startup, once per app. The engine finds implementations in loaded assemblies. Validation of every setup
/// runs before any <see cref="OnBeforeStartAsync"/>, which is where a provider creates its schema or indexes.
/// </summary>
public interface IProviderRuntimeSetup
{
    /// <summary>Returns the configuration errors found; empty when there are none.</summary>
    Task<IList<string>> ValidateAsync(IProviderRuntimeContext context);

    Task OnBeforeStartAsync(IProviderRuntimeContext context);
}

public interface IProviderRuntimeContext
{
    /// <summary>The app's container.</summary>
    IServiceProvider MainServices { get; }

    /// <summary>Every configured cluster, whatever provider it uses.</summary>
    IReadOnlyList<IProviderRuntimeCluster> Clusters { get; }
}

public interface IProviderRuntimeCluster
{
    IClusterConnectionConfig Config { get; }

    /// <summary>The cluster's own container, with what the provider registered in it.</summary>
    IServiceProvider Services { get; }

    /// <summary>The cluster's agent connections, one entry per provider a connection uses.</summary>
    IReadOnlyList<IProviderConnectionConfig> GetAgentConnections();

    /// <summary>The cluster's agent connections, with the side each provider plays.</summary>
    IReadOnlyList<IAgentConnectionConfig> GetAgentConnectionConfigs();

    /// <summary>How far ahead a job can be sent to an agent connection: the configured value, or the default.</summary>
    TimeSpan TransientThreshold { get; }

    /// <summary>
    /// Registers the master fallback agent connection now (it reuses the master storage). The engine otherwise adds it
    /// after the runtime setups ran, so a provider that prepares each agent connection's storage calls this first.
    /// </summary>
    void AddMasterFallbackAgentConnection();
}
