using JobMaster.Sdk.Runners;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.Sdk;

/// <summary>
/// What a library that isn't a storage provider can add to a cluster: its own runners and loaders, or replacements for
/// the engine's. The calls are applied when the cluster is built, after the engine's and the providers' registrations,
/// so they win.
/// </summary>
public interface IClusterExtensionBuilder
{
    /// <summary>Registers the implementation of a cluster runner role. The last registration wins.</summary>
    IClusterExtensionBuilder AddClusterRunner<TRunner, TImplementation>()
        where TRunner : class, IJobMasterRunner
        where TImplementation : class, TRunner;

    /// <summary>
    /// Registers the implementation of a bucket runner role for buckets whose agent connection uses
    /// <paramref name="repoType"/> on the role's side. The last registration wins.
    /// </summary>
    IClusterExtensionBuilder AddBucketRunner<TRunner, TImplementation>(string repoType)
        where TRunner : class, IBucketRunner
        where TImplementation : class, TRunner;

    /// <summary>Adds a runners loader; it runs after the engine's and the providers' loaders.</summary>
    IClusterExtensionBuilder AddRunnersLoader<TImplementation>() where TImplementation : class, IRunnersLoader;

    /// <summary>
    /// Registers services in the cluster's own container (the cluster id and the container are passed), for what the
    /// extension's runners need.
    /// </summary>
    IClusterExtensionBuilder ConfigureServices(Action<string, IServiceCollection> configure);
}

public static class ClusterExtensions
{
    /// <summary>The extension builder behind a JobMaster cluster selector.</summary>
    /// <exception cref="ArgumentException">The object isn't a JobMaster cluster selector.</exception>
    public static IClusterExtensionBuilder From(object selector)
    {
        return selector as IClusterExtensionBuilder
               ?? throw new ArgumentException(
                   $"'{selector?.GetType().FullName}' isn't a JobMaster cluster selector, so an extension can't add to it.",
                   nameof(selector));
    }
}
