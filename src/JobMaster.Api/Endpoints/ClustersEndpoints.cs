using JobMaster.Api.AspNetCore.Internals;
using JobMaster.Sdk.Services;
using JobMaster.Api.Models;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using System.Collections.Generic;

namespace JobMaster.Api.Endpoints;

internal static class ClustersEndpoints
{
    internal static RouteGroupBuilder MapClustersEndpoints(this RouteGroupBuilder group)
    {
        var clusters = group.MapGroup("/clusters").WithTags("Clusters");

        clusters.MapGet("/count", GetClustersCount).Produces<int>();
        clusters.MapGet("/ids", GetClusterIds).Produces<List<string>>();
        clusters.MapGet("/{clusterId}", GetClusterDetail).Produces<ApiClusterModel>();

        return group;
    }

    private static IResult GetClustersCount([FromServices] ApiClusters clusters, CancellationToken ct)
    {
        return Results.Ok(clusters.GetAll(includeNotReady: true).Count);
    }

    private static IResult GetClusterIds([FromServices] ApiClusters clusters, CancellationToken ct)
    {
        var result = clusters.GetAll().Select(x => x.ClusterId).ToList();
        return Results.Ok(result);
    }

    private static IResult GetClusterDetail(
        [FromRoute] string clusterId,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var clusterConnConfig = clusters.TryGet(clusterId, includeNotReady: true);
        if (clusterConnConfig == null)
        {
            return Results.NotFound();
        }

        var service = clusters.GetComponent<IMasterClusterConfigurationService>(clusterConnConfig.ClusterId);
        if (service == null)
        {
            return Results.NotFound();
        }

        // Get() gives the defaults when nothing is saved yet; null only if the service can't read the cluster.
        var model = service.Get();
        if (model == null)
        {
            return Results.NotFound();
        }

        var api = new ApiClusterModel
        {
            ClusterId = clusterConnConfig.ClusterId,
            IsDefault = string.Equals(clusterConnConfig.ClusterId, clusters.DefaultClusterId, StringComparison.OrdinalIgnoreCase),
            RepoType = clusterConnConfig.RepoType,
            DefaultJobTimeout = model.DefaultJobTimeout,
            TransientThreshold = model.TransientThreshold,
            DefaultMaxOfRetryCount = model.DefaultMaxOfRetryCount,
            RetryDelays = model.RetryDelays,
            RetryInterceptor = model.RetryInterceptor,
            ClusterMode = model.ClusterMode.ToApi(),
            MaxMessageByteSize = model.MaxMessageByteSize,
            IanaTimeZoneId = model.IanaTimeZoneId,
            DataRetentionTtl = model.DataRetentionTtl,
            AdditionalConfig = model.AdditionalConfig.GetFullDictionary(),
            Actions = ApiEnabledActions.From(clusters.GetClusterActions(clusterConnConfig.ClusterId)),
        };

        return Results.Ok(api);
    }
}
