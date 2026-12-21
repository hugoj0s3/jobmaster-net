namespace JobMaster.Sdk.Services;

/// <summary>
/// The clusters registered in this app (<c>AddJobMasterCluster</c>), and the components each one runs with.
/// Registered in the app's container by JobMaster.
/// </summary>
public interface IJobMasterClusters
{
    /// <summary>The registered clusters. Without <paramref name="includeNotReady"/>, only those the runtime has started.</summary>
    IReadOnlyList<IClusterConnectionConfig> GetAll(bool includeNotReady = false);

    /// <summary>The cluster with this ID (case ignored), or <c>null</c>. Without <paramref name="includeNotReady"/>, only a started one.</summary>
    IClusterConnectionConfig? TryGet(string clusterId, bool includeNotReady = false);

    /// <summary>The default cluster's ID, or <c>null</c> when none is set yet.</summary>
    string? DefaultClusterId { get; }

    /// <summary>A component or service of the cluster (e.g. <see cref="IMasterJobsService"/>), or <c>null</c> when the cluster or the component isn't there.</summary>
    TComponent? GetComponent<TComponent>(string clusterId) where TComponent : class;
}
