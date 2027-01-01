using JobMaster.Api.AspNetCore.Auth;
using JobMaster.Api.AspNetCore.Internals;
using JobMaster.Sdk;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using JobMaster.Sdk.Serialization;
using System.Text.Json;

namespace JobMaster.Api.Endpoints;

internal static class EndpointUtils
{
    public static RouteGroupBuilder GetJobMasterEndpointGroup(this IEndpointRouteBuilder endpoints)
    {
        var options = endpoints.GetJobMasterApiOptions();
        var basePath = JobMasterApiPath.NormalizeBasePath(options.BasePath);

        var group = endpoints.MapGroup(basePath);
        
        return group;
    }
 
    public static RouteGroupBuilder GetClusterEntityGroup(this RouteGroupBuilder group, string entityName)
    {
        var tag = string.IsNullOrEmpty(entityName)
            ? entityName
            : char.ToUpperInvariant(entityName[0]) + entityName.Substring(1);
        return group.MapGroup("/{clusterId}").MapGroup($"/{entityName}").WithTags(tag);
    }

    public static JobMasterApiOptions GetJobMasterApiOptions(this IEndpointRouteBuilder endpoints)
    {
        return endpoints.ServiceProvider.GetRequiredService<IOptions<JobMasterApiOptions>>().Value;
    }

    // A time without a zone is read as UTC.
    public static DateTime ToUtc(DateTime value)
    {
        if (value.Kind == DateTimeKind.Unspecified)
        {
            return DateTime.SpecifyKind(value, DateTimeKind.Utc);
        }

        return value.ToUniversalTime();
    }

    public static DateTime? ToUtc(DateTime? value)
    {
        if (value == null)
        {
            return null;
        }

        return ToUtc(value.Value);
    }

    public static bool IsObjectOrNull(JsonElement? value)
    {
        if (value == null)
        {
            return true;
        }

        var kind = value.Value.ValueKind;
        return kind == JsonValueKind.Object || kind == JsonValueKind.Null || kind == JsonValueKind.Undefined;
    }

    // Read like stored message data and metadata, so the handler's typed getters see the same values.
    public static IDictionary<string, object?>? ReadValues(JsonElement? value)
    {
        if (value == null || value.Value.ValueKind != JsonValueKind.Object)
        {
            return null;
        }

        var json = value.Value.GetRawText();
        return StorageJson.ReadValues(json);
    }

    // The new item's path: the collection the request was posted to, then its ID.
    public static string ItemLocation(HttpRequest collectionRequest, string id)
    {
        var collectionPath = collectionRequest.PathBase + collectionRequest.Path;
        var trimmedPath = collectionPath.Value?.TrimEnd('/');
        return $"{trimmedPath}/{id}";
    }
}
