using JobMaster.Api.AspNetCore.Internals;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Services;
using JobMaster.Api.Models;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;

namespace JobMaster.Api.Endpoints;

internal static class WorkersEndpoints
{
    internal static RouteGroupBuilder MapWorkersEndpoints(this RouteGroupBuilder group)
    {
        var workers = group.GetClusterEntityGroup("workers");

        workers.MapGet("/", QueryWorkersAsync).Produces<List<ApiAgentWorker>>();
        workers.MapGet("/count", CountWorkersAsync).Produces<int>();
        workers.MapGet("/{workerId}", GetWorkerAsync).Produces<ApiAgentWorker>();

        return group;
    }

    // Only mapped when a cluster has JobMasterApiActions.Workers.
    internal static RouteGroupBuilder MapWorkerActionsEndpoints(this RouteGroupBuilder group)
    {
        var workers = group.GetClusterEntityGroup("workers");

        workers.MapPost("/{workerId}/stop", StopWorkerAsync).Produces(StatusCodes.Status202Accepted);

        return group;
    }

    internal static async Task<IResult> StopWorkerAsync(
        [FromRoute] string clusterId,
        [FromRoute] string workerId,
        [FromBody] ApiStopWorkerRequest? request,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetActionComponent<IMasterAgentWorkersService>(clusterId, JobMasterApiActions.Workers);
        if (service == null)
        {
            return Results.NotFound();
        }

        var mode = request?.Mode;
        if (mode == null || !Enum.IsDefined(typeof(ApiWorkerStopMode), mode.Value))
        {
            return Results.BadRequest("mode is required: 1 (graceful) or 2 (immediate).");
        }

        if (mode == ApiWorkerStopMode.Immediate && request!.GracePeriod != null)
        {
            return Results.BadRequest("gracePeriod is only for a graceful stop.");
        }

        WorkerStopResult result;
        try
        {
            result = await SendStopAsync(service, workerId, mode.Value, request!.GracePeriod);
        }
        catch (ArgumentException ex)
        {
            return Results.BadRequest(ex.Message);
        }

        return result switch
        {
            WorkerStopResult.Accepted => Results.Accepted(),
            WorkerStopResult.NotAccepted => Results.Conflict("The worker can't be stopped: it isn't alive."),
            _ => Results.NotFound(),
        };
    }

    private static Task<WorkerStopResult> SendStopAsync(
        IMasterAgentWorkersService service,
        string workerId,
        ApiWorkerStopMode mode,
        TimeSpan? gracePeriod)
    {
        if (mode == ApiWorkerStopMode.Immediate)
        {
            return service.TryStopImmediatelyAsync(workerId);
        }

        return service.TryStopGracefullyAsync(workerId, gracePeriod);
    }

    private static async Task<IResult> QueryWorkersAsync(
        [FromRoute] string clusterId,
        [AsParameters] ApiAgentWorkerCriteria criteria,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetComponent<IMasterAgentWorkersService>(clusterId);
        if (service == null)
        {
            return Results.NotFound();
        }

        var workers = await service.QueryWorkersAsync(useCache: true);

        workers = FilterWorkers(workers, criteria);

        var apiWorkers = workers.Select(ApiAgentWorker.FromDomain).ToList();
        
        // Apply in-memory sorting
        if (criteria.SortBy != null && !string.IsNullOrWhiteSpace(criteria.SortBy.Property))
        {
            apiWorkers = EndpointSortingUtil.ApplySorting(apiWorkers, criteria.SortBy.Property, criteria.SortBy.Ascending);
        }
        
        // Apply in-memory paging
        var offset = criteria.Offset ?? 0;
        var limit = criteria.CountLimit ?? 25;
        var result = apiWorkers.Skip(offset).Take(limit).ToList();

        return Results.Ok(result);
    }

    private static async Task<IResult> CountWorkersAsync(
        [FromRoute] string clusterId,
        [AsParameters] ApiAgentWorkerCriteria criteria,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetComponent<IMasterAgentWorkersService>(clusterId);
        if (service == null)
        {
            return Results.NotFound();
        }

        var workers = await service.QueryWorkersAsync(useCache: true);

        workers = FilterWorkers(workers, criteria);

        return Results.Ok(workers.Count);
    }

    private static async Task<IResult> GetWorkerAsync(
        [FromRoute] string clusterId,
        string workerId,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetComponent<IMasterAgentWorkersService>(clusterId);
        if (service == null)
        {
            return Results.NotFound();
        }

        var worker = await service.GetWorkerAsync(workerId);
        if (worker == null)
        {
            return Results.NotFound();
        }

        return Results.Ok(ApiAgentWorker.FromDomain(worker));
    }

    // Shared by the list and count endpoints so their filters can't drift apart (they once compared lanes differently).
    internal static IList<AgentWorkerRecord> FilterWorkers(IList<AgentWorkerRecord> workers, ApiAgentWorkerCriteria criteria)
    {
        if (!string.IsNullOrEmpty(criteria.WorkerLane))
            workers = workers.Where(w => string.Equals(w.WorkerLane, criteria.WorkerLane, StringComparison.OrdinalIgnoreCase)).ToList();
        if (criteria.Mode.HasValue)
            workers = workers.Where(w => w.Mode.ToApi() == criteria.Mode.Value).ToList();
        if (criteria.IsAlive.HasValue)
            workers = workers.Where(w => w.IsAlive() == criteria.IsAlive.Value).ToList();
        if (!string.IsNullOrEmpty(criteria.AgentConnectionId))
            workers = workers.Where(w => string.Equals(w.AgentConnectionId, criteria.AgentConnectionId, StringComparison.OrdinalIgnoreCase)).ToList();
        if (!string.IsNullOrEmpty(criteria.HostId))
            workers = workers.Where(w => string.Equals(w.HostId, criteria.HostId, StringComparison.OrdinalIgnoreCase)).ToList();

        return workers;
    }
}