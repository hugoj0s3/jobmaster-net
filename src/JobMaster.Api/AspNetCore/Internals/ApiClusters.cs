using JobMaster.Sdk;
using JobMaster.Sdk.Services;
using Microsoft.Extensions.Options;

namespace JobMaster.Api.AspNetCore.Internals;

/// <summary>
/// The app's clusters as the API serves them: a cluster disabled with <see cref="JobMasterApiOptions.DisableCluster"/>
/// is treated as unknown.
/// </summary>
internal sealed class ApiClusters
{
    private readonly IJobMasterClusters appClusters;
    private readonly JobMasterApiOptions options;

    public ApiClusters(IJobMasterClusters appClusters, IOptions<JobMasterApiOptions> options)
    {
        this.appClusters = appClusters;
        this.options = options.Value;
    }

    /// <summary>The default cluster's ID, or <c>null</c> when there's none or the API doesn't serve it.</summary>
    public string? DefaultClusterId
    {
        get
        {
            var defaultClusterId = appClusters.DefaultClusterId;
            return defaultClusterId != null && options.IsClusterServed(defaultClusterId) ? defaultClusterId : null;
        }
    }

    public IReadOnlyList<IClusterConnectionConfig> GetAll(bool includeNotReady = false)
    {
        return appClusters.GetAll(includeNotReady).Where(c => options.IsClusterServed(c.ClusterId)).ToList();
    }

    public IClusterConnectionConfig? TryGet(string clusterId, bool includeNotReady = false)
    {
        return options.IsClusterServed(clusterId) ? appClusters.TryGet(clusterId, includeNotReady) : null;
    }

    /// <summary>A service of a started cluster the API serves, or <c>null</c> (the endpoint answers 404).</summary>
    public TComponent? GetComponent<TComponent>(string clusterId) where TComponent : class
    {
        return options.IsClusterServed(clusterId) ? appClusters.GetComponent<TComponent>(clusterId) : null;
    }

    /// <summary>
    /// A service an action endpoint calls, or <c>null</c> (the endpoint answers 404) when the cluster isn't served or
    /// doesn't have <paramref name="actions"/>.
    /// </summary>
    public TComponent? GetActionComponent<TComponent>(string clusterId, JobMasterApiActions actions) where TComponent : class
    {
        if (!options.AreClusterActionsEnabled(clusterId, actions))
        {
            return null;
        }

        return GetComponent<TComponent>(clusterId);
    }

    /// <summary>The groups of action endpoints the cluster has.</summary>
    public JobMasterApiActions GetClusterActions(string clusterId)
    {
        return options.GetClusterActions(clusterId);
    }
}
