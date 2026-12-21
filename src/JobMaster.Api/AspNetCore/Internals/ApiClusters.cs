using JobMaster.Sdk;
using JobMaster.Sdk.Services;
using Microsoft.Extensions.Options;

namespace JobMaster.Api.AspNetCore.Internals;

/// <summary>
/// The app's clusters as the API serves them: a cluster left out by <see cref="JobMasterApiOptions.ExposeClusters"/>
/// or <see cref="JobMasterApiOptions.HideClusters"/> is treated as unknown.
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
            return defaultClusterId != null && options.IsClusterExposed(defaultClusterId) ? defaultClusterId : null;
        }
    }

    public IReadOnlyList<IClusterConnectionConfig> GetAll(bool includeNotReady = false)
    {
        return appClusters.GetAll(includeNotReady).Where(c => options.IsClusterExposed(c.ClusterId)).ToList();
    }

    public IClusterConnectionConfig? TryGet(string clusterId, bool includeNotReady = false)
    {
        return options.IsClusterExposed(clusterId) ? appClusters.TryGet(clusterId, includeNotReady) : null;
    }

    /// <summary>A service of a started cluster the API serves, or <c>null</c> (the endpoint answers 404).</summary>
    public TComponent? GetComponent<TComponent>(string clusterId) where TComponent : class
    {
        return options.IsClusterExposed(clusterId) ? appClusters.GetComponent<TComponent>(clusterId) : null;
    }
}
