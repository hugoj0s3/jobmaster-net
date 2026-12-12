using JobMaster.Sdk.Utils;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using JobMaster.Api.AspNetCore.Auth;
using JobMaster.Api.AspNetCore.Swagger;
using JobMaster.Api.Endpoints;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

namespace JobMaster.Api.AspNetCore;

internal static class JobMasterApiEndpointRouteBuilderExtensions
{
    private const string ResolvedIdentityItemKey = "JobMaster.ResolvedIdentity";

    /// <summary>Retrieves the identity already resolved by <see cref="MapJobMasterApi"/>'s endpoint filter for this request.</summary>
    internal static JobMasterApiIdentity? GetResolvedIdentity(HttpContext httpContext) =>
        httpContext.Items.TryGetValue(ResolvedIdentityItemKey, out var value) ? value as JobMasterApiIdentity : null;

    public static IEndpointRouteBuilder MapJobMasterApi(this IEndpointRouteBuilder endpoints)
    {
        var group = endpoints.GetJobMasterEndpointGroup();
        var options = endpoints.GetJobMasterApiOptions();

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

        return endpoints;
    }

    private static void LogRequest(EndpointFilterInvocationContext context, JobMasterApiIdentity identity)
    {
        // 1. Try route value, then fallback to default cluster config, or skip if neither exists.
        var clusterId = context.HttpContext.GetRouteValue("clusterId")?.ToString() 
                        ?? JobMasterClusterConnectionConfig.Default?.ClusterId;

        if (string.IsNullOrWhiteSpace(clusterId)) return;

        try 
        {
            // 2. Resolve the cluster-specific factory
            var factory = JobMasterClusterAwareComponentFactories.GetFactory(clusterId);
            var logger = factory?.GetService<IJobMasterLogger>();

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
