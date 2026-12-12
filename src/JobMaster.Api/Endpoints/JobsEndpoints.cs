using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using JobMaster.Api.Models;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using JobMaster.Sdk.Models;

namespace JobMaster.Api.Endpoints;

internal static class JobsEndpoints
{
    internal static RouteGroupBuilder MapJobsEndpoints(this RouteGroupBuilder group)
    {
        var jobs = group.GetClusterEntityGroup("jobs");

        jobs.MapGet("/", QueryJobsAsync).Produces<List<ApiJobModel>>();
        jobs.MapGet("/count", CountJobsAsync).Produces<int>();
        jobs.MapGet("/{id}", GetJobAsync).Produces<ApiJobModel>();
        jobs.MapGet("/{id}/executions", GetJobExecutionsAsync).Produces<List<ApiJobExecution>>();

        return group;
    }

    private static async Task<IResult> QueryJobsAsync(
        [FromRoute] string clusterId,
        [AsParameters] ApiJobQueryCriteria criteria,
        CancellationToken ct)
    {
        var service = EndpointUtils.GetClusterAwareComponent<IMasterJobsService>(clusterId);
        if (service == null)
        {
            return Results.NotFound();
        }

        JobQueryCriteria domainCriteria;
        try
        {
            domainCriteria = criteria.ToDomainCriteria();
        }
        catch (Exception)
        {
            return Results.BadRequest("Invalid query criteria.");
        }

        var result = await service.QueryAsync(domainCriteria);
        var api = result
            .Select(x => ApiJobModel.FromDomain(x))
            .ToList();

        return Results.Ok(api);
    }

    private static Task<IResult> CountJobsAsync(
        [FromRoute] string clusterId,
        [AsParameters] ApiJobQueryCriteria criteria,
        CancellationToken ct)
    {
        var service = EndpointUtils.GetClusterAwareComponent<IMasterJobsService>(clusterId);
        if (service == null)
        {
            return Task.FromResult(Results.NotFound() as IResult);
        }

        JobQueryCriteria domainCriteria;
        try
        {
            domainCriteria = criteria.ToDomainCriteria();
        }
        catch (Exception)
        {
            return Task.FromResult(Results.BadRequest("Invalid query criteria.") as IResult);
        }

        var result = service.Count(domainCriteria);
        return Task.FromResult(Results.Ok(result) as IResult);
    }

    private static async Task<IResult> GetJobAsync(
        [FromRoute] string clusterId,
        [FromRoute] string id,
        CancellationToken ct)
    {
        var service = EndpointUtils.GetClusterAwareComponent<IMasterJobsService>(clusterId);
        if (service == null)
        {
            return Results.NotFound();
        }

        Guid guid;
        try
        {
            guid = GuidBase64Util.ParseFlexible(id);
        }
        catch (Exception)
        {
            return Results.BadRequest($"Invalid job id '{id}'.");
        }

        var result = await service.GetAsync(guid);
        if (result == null)
        {
            return Results.NotFound();
        }
        
        return Results.Ok(ApiJobModel.FromDomain(result));
    }

    private static async Task<IResult> GetJobExecutionsAsync(
        [FromRoute] string clusterId,
        [FromRoute] string id,
        CancellationToken ct)
    {
        var service = EndpointUtils.GetClusterAwareComponent<IMasterJobsService>(clusterId);
        if (service == null)
        {
            return Results.NotFound();
        }

        Guid guid;
        try
        {
            guid = GuidBase64Util.ParseFlexible(id);
        }
        catch (Exception)
        {
            return Results.BadRequest($"Invalid job id '{id}'.");
        }

        var executions = await service.QueryJobExecutionsAsync(guid);
        var result = executions
            .Select(ApiJobExecution.FromDomain)
            .ToList();

        return Results.Ok(result);
    }
}
