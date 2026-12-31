using JobMaster.Sdk.Utils;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using JobMaster.Api.AspNetCore.Auth;
using JobMaster.Api.AspNetCore.Swagger;
using JobMaster.Api.Endpoints;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;
using JobMaster.Sdk.Services;
using JobMaster.Api.AspNetCore.Internals;

namespace JobMaster.Api.AspNetCore;

internal static class JobMasterApiEndpointRouteBuilderExtensions
{
    private const string ResolvedIdentityItemKey = "JobMaster.ResolvedIdentity";

    /// <summary>Retrieves the identity already resolved by <see cref="MapJobMasterApi"/>'s endpoint filter for this request.</summary>
    internal static JobMasterApiIdentity? GetResolvedIdentity(HttpContext httpContext) =>
        httpContext.Items.TryGetValue(ResolvedIdentityItemKey, out var value) ? value as JobMasterApiIdentity : null;

    public static IEndpointRouteBuilder MapJobMasterApi(this IEndpointRouteBuilder endpoints)
    {
        var appClusters = endpoints.ServiceProvider.GetService<IJobMasterClusters>()
            ?? throw new InvalidOperationException(
                "JobMaster.Api serves the app's clusters: add one with AddJobMasterCluster(...) before MapJobMasterApi().");

        var group = endpoints.GetJobMasterEndpointGroup();
        var options = endpoints.GetJobMasterApiOptions();
        EnsureListedClustersExist(options, appClusters);

        group.WithGroupName(JobMasterApiSwaggerSupport.DocName)
            .AddEndpointFilter(async (context, next) =>
            {
                var identityProvider =
                    context.HttpContext.RequestServices.GetRequiredService<IJobMasterIdentityProvider>();
                var authProvider = context.HttpContext.RequestServices
                    .GetRequiredService<IJobMasterAuthorizationProvider>();
                var identity = await identityProvider.GetIdentityAsync(context.HttpContext);
                context.HttpContext.Items[ResolvedIdentityItemKey] = identity;

                var opt = context.HttpContext.RequestServices.GetRequiredService<IOptions<JobMasterApiOptions>>().Value;
                if (options.EnableLogging)
                {
                    LogRequest(context, identity);
                }

                if (opt.RequireAuthentication)
                {
                    if (!identity.IsAuthenticated) return Results.Unauthorized();

                    if (!await authProvider.IsAuthorizedAsync(identity, context.HttpContext))
                    {
                        return Results.Forbid();
                    }
                }

                return await next(context);
            });
        
        group.MapWhoAmIEndpoints();
        group.MapBucketsEndpoints();
        group.MapClustersEndpoints();
        group.MapWorkersEndpoints();
        group.MapAgentConnectionsEndpoints();
        group.MapHostsEndpoints();
        group.MapLogsEndpoints();
        group.MapJobsEndpoints();
        group.MapRecurringSchedulesEndpoints();
        MapEnabledActions(group, options);

        return endpoints;
    }

    // A group no cluster has gets no routes at all; a cluster without it gets a 404 from the endpoint.
    private static void MapEnabledActions(RouteGroupBuilder group, JobMasterApiOptions options)
    {
        if (options.AreActionsEnabledForAnyCluster(JobMasterApiActions.Jobs))
        {
            group.MapJobActionsEndpoints();
        }

        if (options.AreActionsEnabledForAnyCluster(JobMasterApiActions.RecurringSchedules))
        {
            group.MapRecurringScheduleActionsEndpoints();
        }

        if (options.AreActionsEnabledForAnyCluster(JobMasterApiActions.Workers))
        {
            group.MapWorkerActionsEndpoints();
        }
    }

    /// <summary>An ID given to <c>SetClusterActions</c> / <c>DisableCluster</c> must be a cluster registered in the app.</summary>
    internal static void EnsureListedClustersExist(JobMasterApiOptions options, IJobMasterClusters appClusters)
    {
        var unknown = options.ListedClusterIds
            .Where(id => appClusters.TryGet(id, includeNotReady: true) == null)
            .ToList();
        if (unknown.Count > 0)
        {
            throw new InvalidOperationException(
                $"SetClusterActions / DisableCluster name clusters that aren't registered in this app: {string.Join(", ", unknown)}. " +
                "Register them with AddJobMasterCluster(...) or fix the IDs.");
        }
    }

    private static void LogRequest(EndpointFilterInvocationContext context, JobMasterApiIdentity identity)
    {
        var clusters = context.HttpContext.RequestServices.GetRequiredService<ApiClusters>();

        // 1. Try route value, then fallback to the default cluster, or skip if neither exists.
        var clusterId = context.HttpContext.GetRouteValue("clusterId")?.ToString()
                        ?? clusters.DefaultClusterId;

        if (string.IsNullOrWhiteSpace(clusterId)) return;

        try 
        {
            // 2. Resolve the cluster's log (null for an unknown or not started cluster)
            var logger = clusters.GetComponent<IJobMasterLogWriter>(clusterId!);

            if (logger == null) return;

            // 3. Build a structured log message
            // TraceIdentifier is perfect here for the referenceId (links the log to the specific HTTP request)
            var logMessage = 
                $"API Access | {context.HttpContext.Request.Method} {context.HttpContext.Request.Path} | Subject: {identity.Subject ?? "Anonymous"}";
            
            var referenceId = JobMasterStringUtils.SanitizeForId(context.HttpContext.TraceIdentifier);

            logger.Info(
                message: logMessage,
                category: JobMasterLogCategory.Api,
                referenceId: referenceId
            );
        }
        catch 
        {
            // Silently fail logging to avoid crashing the API if a cluster factory is missing
        }
    }
}
