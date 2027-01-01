using JobMaster.Api.AspNetCore.Internals;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using JobMaster.Api.Models;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;
using System.Text.Json;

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

    // Only mapped when a cluster has JobMasterApiActions.Jobs.
    internal static RouteGroupBuilder MapJobActionsEndpoints(this RouteGroupBuilder group)
    {
        var jobs = group.GetClusterEntityGroup("jobs");

        jobs.MapPost("/", ScheduleJobAsync).Produces<ApiJobModel>(StatusCodes.Status201Created);
        jobs.MapPost("/{id}/cancel", CancelJobAsync).Produces(StatusCodes.Status204NoContent);
        jobs.MapPost("/{id}/abort", AbortJobAsync).Produces(StatusCodes.Status202Accepted);
        jobs.MapPost("/{id}/reschedule", RescheduleJobAsync).Produces(StatusCodes.Status204NoContent);

        return group;
    }

    internal static async Task<IResult> ScheduleJobAsync(
        [FromRoute] string clusterId,
        [FromBody] ApiScheduleJobRequest? request,
        [FromServices] ApiClusters clusters,
        HttpRequest httpRequest,
        CancellationToken ct)
    {
        var actions = clusters.GetActionComponent<IJobMasterSchedulerClusterAware>(clusterId, JobMasterApiActions.Jobs);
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
        JobRecord job;
        try
        {
            job = await actions.ScheduleJobAsync(scheduleRequest);
        }
        catch (ArgumentException ex)
        {
            return Results.BadRequest(ex.Message);
        }
        catch (InvalidOperationException ex)
        {
            return Results.Conflict(ex.Message);
        }

        var model = ApiJobModel.FromDomain(job);
        var collectionPath = httpRequest.PathBase + httpRequest.Path;
        var location = $"{collectionPath.Value?.TrimEnd('/')}/{model.Id}";
        return Results.Created(location, model);
    }

    // The engine checks the values themselves (timeout above zero, retries, priority enabled, message size).
    private static string? FindMissingOrInvalidValue(ApiScheduleJobRequest? request)
    {
        if (request == null)
        {
            return "A body is required.";
        }

        if (string.IsNullOrWhiteSpace(request.JobDefinitionId))
        {
            return "jobDefinitionId is required.";
        }

        if (request.ScheduledAt == null)
        {
            return "scheduledAt is required.";
        }

        if (request.Priority == null || !Enum.IsDefined(typeof(JobPriority), request.Priority.Value))
        {
            return "priority is required: 1 (very low) to 5 (critical).";
        }

        if (request.Timeout == null)
        {
            return "timeout is required.";
        }

        if (request.MaxNumberOfRetries == null)
        {
            return "maxNumberOfRetries is required.";
        }

        if (!IsObjectOrNull(request.MsgData))
        {
            return "msgData must be a JSON object.";
        }

        if (!IsObjectOrNull(request.Metadata))
        {
            return "metadata must be a JSON object.";
        }

        return null;
    }

    private static bool IsObjectOrNull(JsonElement? value)
    {
        if (value == null)
        {
            return true;
        }

        var kind = value.Value.ValueKind;
        return kind == JsonValueKind.Object || kind == JsonValueKind.Null || kind == JsonValueKind.Undefined;
    }

    private static JobScheduleRequestRecord ToScheduleRequest(ApiScheduleJobRequest request)
    {
        return new JobScheduleRequestRecord
        {
            JobDefinitionId = request.JobDefinitionId!,
            ScheduledAt = ToUtc(request.ScheduledAt!.Value),
            Priority = request.Priority!.Value.ToRecord(),
            Timeout = request.Timeout!.Value,
            MaxNumberOfRetries = request.MaxNumberOfRetries!.Value,
            WorkerLane = request.WorkerLane,
            MsgData = ReadValues(request.MsgData),
            Metadata = ReadValues(request.Metadata),
        };
    }

    // Read like stored message data and metadata, so the handler's typed getters see the same values.
    private static IDictionary<string, object?>? ReadValues(JsonElement? value)
    {
        if (value == null || value.Value.ValueKind != JsonValueKind.Object)
        {
            return null;
        }

        var json = value.Value.GetRawText();
        return StorageJson.ReadValues(json);
    }

    internal static async Task<IResult> CancelJobAsync(
        [FromRoute] string clusterId,
        [FromRoute] string id,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var actions = clusters.GetActionComponent<IJobMasterSchedulerClusterAware>(clusterId, JobMasterApiActions.Jobs);
        if (actions == null)
        {
            return Results.NotFound();
        }

        var jobId = TryParseJobId(id);
        if (jobId == null)
        {
            return Results.BadRequest($"Invalid job id '{id}'.");
        }

        var cancelled = await actions.CancelJobAsync(jobId.Value);
        if (cancelled)
        {
            return Results.NoContent();
        }

        return await NotFoundOrConflictAsync(clusters, clusterId, jobId.Value, CantCancelMessage);
    }

    internal static async Task<IResult> AbortJobAsync(
        [FromRoute] string clusterId,
        [FromRoute] string id,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var actions = clusters.GetActionComponent<IJobMasterSchedulerClusterAware>(clusterId, JobMasterApiActions.Jobs);
        if (actions == null)
        {
            return Results.NotFound();
        }

        var jobId = TryParseJobId(id);
        if (jobId == null)
        {
            return Results.BadRequest($"Invalid job id '{id}'.");
        }

        var result = await actions.TryAbortJobAsync(jobId.Value);
        return result switch
        {
            JobAbortRecordResult.Accepted => Results.Accepted(),
            JobAbortRecordResult.NotAccepted => Results.Conflict(CantAbortMessage),
            _ => Results.NotFound(),
        };
    }

    internal static async Task<IResult> RescheduleJobAsync(
        [FromRoute] string clusterId,
        [FromRoute] string id,
        [FromBody] ApiRescheduleJobRequest? request,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var actions = clusters.GetActionComponent<IJobMasterSchedulerClusterAware>(clusterId, JobMasterApiActions.Jobs);
        if (actions == null)
        {
            return Results.NotFound();
        }

        var jobId = TryParseJobId(id);
        if (jobId == null)
        {
            return Results.BadRequest($"Invalid job id '{id}'.");
        }

        if (request?.ScheduledAt == null)
        {
            return Results.BadRequest("scheduledAt is required.");
        }

        var scheduledAt = ToUtc(request.ScheduledAt.Value);
        bool rescheduled;
        try
        {
            rescheduled = await actions.RescheduleAsync(jobId.Value, scheduledAt);
        }
        catch (ArgumentException ex)
        {
            return Results.BadRequest(ex.Message);
        }
        catch (InvalidOperationException ex)
        {
            return Results.Conflict(ex.Message);
        }

        if (rescheduled)
        {
            return Results.NoContent();
        }

        return await NotFoundOrConflictAsync(clusters, clusterId, jobId.Value, CantRescheduleMessage);
    }

    private const string CantCancelMessage =
        "The job can't be cancelled: it's running or finished, or due to start too soon and a worker may already have it.";

    private const string CantAbortMessage =
        "The job can't be aborted: it has ended, or it can still be cancelled (cancel it instead).";

    private const string CantRescheduleMessage = "The job can't be rescheduled: it hasn't finished.";

    // An action answered false: the job is missing (404) or in a state the action refuses (409).
    private static async Task<IResult> NotFoundOrConflictAsync(ApiClusters clusters, string clusterId, Guid jobId, string conflictMessage)
    {
        var jobsService = clusters.GetComponent<IMasterJobsService>(clusterId);
        if (jobsService == null)
        {
            return Results.NotFound();
        }

        var job = await jobsService.GetAsync(jobId);
        if (job == null)
        {
            return Results.NotFound();
        }

        return Results.Conflict(conflictMessage);
    }

    private static Guid? TryParseJobId(string id)
    {
        try
        {
            return GuidBase64Util.ParseFlexible(id);
        }
        catch (Exception)
        {
            return null;
        }
    }

    // A time without a zone is read as UTC.
    private static DateTime ToUtc(DateTime value)
    {
        if (value.Kind == DateTimeKind.Unspecified)
        {
            return DateTime.SpecifyKind(value, DateTimeKind.Utc);
        }

        return value.ToUniversalTime();
    }

    private static async Task<IResult> QueryJobsAsync(
        [FromRoute] string clusterId,
        [AsParameters] ApiJobQueryCriteria criteria,
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetComponent<IMasterJobsService>(clusterId);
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
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetComponent<IMasterJobsService>(clusterId);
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
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetComponent<IMasterJobsService>(clusterId);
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
        [FromServices] ApiClusters clusters,
        CancellationToken ct)
    {
        var service = clusters.GetComponent<IMasterJobsService>(clusterId);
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
