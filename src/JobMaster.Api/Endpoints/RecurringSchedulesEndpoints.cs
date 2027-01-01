using JobMaster.Api.AspNetCore.Internals;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using JobMaster.Api.Models;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using JobMaster.Sdk.Models;

namespace JobMaster.Api.Endpoints;

internal static class RecurringSchedulesEndpoints
{
    internal static RouteGroupBuilder MapRecurringSchedulesEndpoints(this RouteGroupBuilder group)
    {
        var schedules = group.GetClusterEntityGroup("recurring-schedules");

        schedules.MapGet("/", QueryRecurringSchedulesAsync).Produces<List<ApiRecurringScheduleModel>>();
        schedules.MapGet("/count", CountRecurringSchedulesAsync).Produces<int>();
        schedules.MapGet("/{id}", GetRecurringScheduleAsync).Produces<ApiRecurringScheduleModel>();

        return group;
    }

    // Only mapped when a cluster has JobMasterApiActions.RecurringSchedules.
    internal static RouteGroupBuilder MapRecurringScheduleActionsEndpoints(this RouteGroupBuilder group)
    {
        var schedules = group.GetClusterEntityGroup("recurring-schedules");

        schedules.MapPost("/", ScheduleRecurringAsync).Produces<ApiRecurringScheduleModel>(StatusCodes.Status201Created);
        schedules.MapPost("/{id}/cancel", CancelRecurringScheduleAsync).Produces(StatusCodes.Status204NoContent);

        return group;
    }

    internal static async Task<IResult> ScheduleRecurringAsync(
        [FromRoute] string clusterId,
        [FromBody] ApiScheduleRecurringRequest? request,
        [FromServices] ApiClusters clusters,
        HttpRequest httpRequest,
        CancellationToken ct)
    {
        var actions = clusters.GetActionComponent<IJobMasterSchedulerClusterAware>(clusterId, JobMasterApiActions.RecurringSchedules);
        if (actions == null)
        {
            return Results.NotFound();
        }

        var error = FindMissingOrInvalidValue(request);
        if (error != null)
        {
            return Results.BadRequest(error);
        }

        var scheduleRequest = ToScheduleRequest(request!);
        RecurringScheduleRecord schedule;
        try
        {
            schedule = await actions.ScheduleRecurringAsync(scheduleRequest);
        }
        catch (ArgumentException ex)
        {
            return Results.BadRequest(ex.Message);
        }
        catch (InvalidOperationException ex)
        {
            return Results.Conflict(ex.Message);
        }

        var model = ApiRecurringScheduleModel.FromDomain(schedule);
        var location = EndpointUtils.ItemLocation(httpRequest, model.Id);
        return Results.Created(location, model);
    }

    // The engine checks the values themselves (expression, timeout, retries, dates, priority enabled, message size).
    private static string? FindMissingOrInvalidValue(ApiScheduleRecurringRequest? request)
    {
        if (request == null)
        {
            return "A body is required.";
        }

        if (string.IsNullOrWhiteSpace(request.JobDefinitionId))
        {
            return "jobDefinitionId is required.";
        }

        if (string.IsNullOrWhiteSpace(request.ExpressionTypeId))
        {
            return "expressionTypeId is required.";
        }

        if (string.IsNullOrWhiteSpace(request.Expression))
        {
            return "expression is required.";
        }

        if (request.Priority != null && !Enum.IsDefined(typeof(JobPriority), request.Priority.Value))
        {
            return "priority must be 1 (very low) to 5 (critical), or null for the handler's.";
        }

        if (!EndpointUtils.IsObjectOrNull(request.MsgData))
        {
            return "msgData must be a JSON object.";
        }

        if (!EndpointUtils.IsObjectOrNull(request.Metadata))
        {
            return "metadata must be a JSON object.";
        }

        return null;
    }

    private static RecurringScheduleRequestRecord ToScheduleRequest(ApiScheduleRecurringRequest request)
    {
        return new RecurringScheduleRequestRecord
        {
            JobDefinitionId = request.JobDefinitionId!,
            ExpressionTypeId = request.ExpressionTypeId!,
            Expression = request.Expression!,
            Priority = request.Priority?.ToRecord(),
            Timeout = request.Timeout,
            MaxNumberOfRetries = request.MaxNumberOfRetries,
            WorkerLane = request.WorkerLane,
            StartAfter = EndpointUtils.ToUtc(request.StartAfter),
            EndBefore = EndpointUtils.ToUtc(request.EndBefore),
            MsgData = EndpointUtils.ReadValues(request.MsgData),
            Metadata = EndpointUtils.ReadValues(request.Metadata),
        };
    }

    internal static async Task<IResult> CancelRecurringScheduleAsync(
        [FromRoute] string clusterId,
        [FromRoute] string id,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var actions = clusters.GetActionComponent<IJobMasterSchedulerClusterAware>(clusterId, JobMasterApiActions.RecurringSchedules);
        if (actions == null)
        {
            return Results.NotFound();
        }

        Guid scheduleId;
        try
        {
            scheduleId = GuidBase64Util.ParseFlexible(id);
        }
        catch (Exception)
        {
            return Results.BadRequest($"Invalid recurring schedule id '{id}'.");
        }

        var cancelled = await actions.CancelRecurringAsync(scheduleId);
        if (cancelled)
        {
            return Results.NoContent();
        }

        // false: missing (404), or already ended (409).
        var schedulesService = clusters.GetComponent<IMasterRecurringSchedulesService>(clusterId);
        if (schedulesService == null)
        {
            return Results.NotFound();
        }

        var schedule = await schedulesService.GetAsync(scheduleId);
        if (schedule == null)
        {
            return Results.NotFound();
        }

        return Results.Conflict("The recurring schedule can't be cancelled: it has already ended.");
    }

    private static async Task<IResult> QueryRecurringSchedulesAsync(
        [FromRoute] string clusterId,
        [AsParameters] ApiRecurringScheduleQueryCriteria criteria,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetComponent<IMasterRecurringSchedulesService>(clusterId);
        if (service == null)
        {
            return Results.NotFound();
        }

        RecurringScheduleQueryCriteria domainCriteria;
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
            .Select(ApiRecurringScheduleModel.FromDomain)
            .ToList();

        return Results.Ok(api);
    }

    private static Task<IResult> CountRecurringSchedulesAsync(
        [FromRoute] string clusterId,
        [AsParameters] ApiRecurringScheduleQueryCriteria criteria,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetComponent<IMasterRecurringSchedulesService>(clusterId);
        if (service == null)
        {
            return Task.FromResult(Results.NotFound() as IResult);
        }

        RecurringScheduleQueryCriteria domainCriteria;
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

    private static async Task<IResult> GetRecurringScheduleAsync(
        [FromRoute] string clusterId,
        [FromRoute] string id,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetComponent<IMasterRecurringSchedulesService>(clusterId);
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
            return Results.BadRequest($"Invalid recurring schedule id '{id}'.");
        }

        var result = await service.GetAsync(guid);
        if (result == null)
        {
            return Results.NotFound();
        }

        return Results.Ok(ApiRecurringScheduleModel.FromDomain(result));
    }
}
