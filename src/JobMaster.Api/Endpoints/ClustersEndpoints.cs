using JobMaster.Sdk.Services;
using JobMaster.Api.Models;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Models;
using JobMaster.Engine.Abstractions.Services.Master;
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

        clusters.MapGet("/count", GetClustersCount);
        clusters.MapGet("/ids", GetClusterIds);
        clusters.MapGet("/{clusterId}", GetClusterDetail);

        return group;
    }

    private static IResult GetClustersCount(CancellationToken ct)
    {
        return Results.Ok(JobMasterClusterConnectionConfig.ClusterCount);
    }

    private static IResult GetClusterIds(CancellationToken ct)
    {
        var result = JobMasterClusterConnectionConfig.GetReadyConfigs().Select(x => x.ClusterId).ToList();
        return Results.Ok(result);
    }

    private static IResult GetClusterDetail(
        [FromRoute] string clusterId,
        CancellationToken ct)
    {
        var clusterConnConfig = JobMasterClusterConnectionConfig.TryGet(clusterId, includeNotReady: true);
        if (clusterConnConfig == null)
        {
            return Results.NotFound();
        }

        var service = EndpointUtils.GetClusterAwareComponent<IMasterClusterConfigurationService>(clusterConnConfig.ClusterId);
        if (service == null)
        {
            return Results.NotFound();
        }

        var model = service.Get() ?? ClusterConfigurationMapper.Default(clusterConnConfig.ClusterId);
        var api = new ApiClusterModel
        {
            ClusterId = clusterConnConfig.ClusterId,
            RepoType = clusterConnConfig.RepoType,
            DefaultJobTimeout = model.DefaultJobTimeout,
            TransientThreshold = model.TransientThreshold,
            DefaultMaxOfRetryCount = model.DefaultMaxOfRetryCount,
            RetryDelays = model.RetryDelays,
            RetryInterceptor = model.RetryInterceptor,
            ClusterMode = model.ClusterMode.ToPublic(),
            MaxMessageByteSize = model.MaxMessageByteSize,
            IanaTimeZoneId = model.IanaTimeZoneId,
            DataRetentionTtl = model.DataRetentionTtl,
            AdditionalConfig = model.AdditionalConfig.GetFullDictionary(),
        };

        return Results.Ok(api);
    }
}
