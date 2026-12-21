using JobMaster.Api.AspNetCore.Auth.ApiKeys;
using JobMaster.Api.AspNetCore.Auth.UsersAndPasswords;
using System;
using System.Collections.Generic;
using System.Linq;
using JobMaster.Api.AspNetCore.Auth.JwtBearers;

namespace JobMaster.Api;

public sealed class JobMasterApiOptions
{
    /// <summary>
    ///  Require authentication for all API endpoints. Default is false.
    /// </summary>
    public bool RequireAuthentication { get; set; } = false;
    
    /// <summary>
    ///  Base path for the JobMaster API. Default is "/jm-api".
    /// </summary>
    public string BasePath { get; set; } = "/jm-api";
    
    /// <summary>
    /// Enable Swagger UI for API documentation.
    /// </summary>
    public bool EnableSwagger { get; set; } = false;
    
    /// <summary>Returns the list of authentication types currently configured.</summary>
    public IList<JobMasterApiAuthenticationType> GetAuthenticationTypesSupported()
    {
        return AuthenticationTypesSupported.ToList();
    }
    
    /// <summary>
    /// Configures API Key authentication.
    /// </summary>
    /// <returns></returns>
    public IApiKeyAuthConfigSelector UseApiKeyAuth() => new ApiKeyAuthConfigSelector(this);
    
    /// <summary>
    /// Configure User/Password authentication.
    /// </summary>
    /// <returns></returns>
    
    public IApiUserPwdAuthConfigSelector UseUserPwdAuth() => new ApiUserPwdAuthConfigSelector(this);

    /// <summary>
    /// Configure JWT Bearer authentication.
    /// </summary>
    /// <returns></returns>
    public IJwtBearerAuthConfigSelector UseJwtBearerAuth() => new JwtBearerAuthConfigSelector(this);
    
    /// <summary>
    /// Use custom JobMaster identity provider. it excludes all ApiKey, UserPwd and JwtBearer authentication configuration.
    /// </summary>
    /// <returns></returns>
    public void UseCustomizeJobMasterIdentityProvider<T>() where T : class, IJobMasterIdentityProvider
    {
        JobMasterIdentityProviderType = typeof(T);
    }
    
    /// <summary>
    /// Use custom JobMaster authorization provider. By default, is all or nothing. If the user is authenticated, it is authorized.
    /// </summary>
    /// <returns></returns>
    public void UseCustomizeJobMasterAuthorizationProvider<T>() where T : class, IJobMasterAuthorizationProvider
    {
        JobMasterAuthorizationProviderType = typeof(T);
    }

    internal void EnsureUserPwdOptionsIsEnabled()
    {
        if (UserPwdOptions == null)
        {
            UserPwdOptions = new JobMasterUserPwdOptions();
        }
        
        AuthenticationTypesSupported.Add(JobMasterApiAuthenticationType.UserPwd);
    }

    internal ISet<JobMasterApiAuthenticationType> AuthenticationTypesSupported { get; set; } 
        = new HashSet<JobMasterApiAuthenticationType>();
    
    internal JobMasterApiKeyOptions? ApiKeyOptions { get; set; } = new JobMasterApiKeyOptions();
    
    internal JobMasterUserPwdOptions? UserPwdOptions { get; set; } = new JobMasterUserPwdOptions();

    internal JobMasterJwtBearerOptions? JwtBearerOptions { get; set; } = new JobMasterJwtBearerOptions();
    
    internal void EnsureApiKeyOptionsIsEnabled()
    {
        if (ApiKeyOptions == null)
        {
            ApiKeyOptions = new JobMasterApiKeyOptions();
        }

        AuthenticationTypesSupported.Add(JobMasterApiAuthenticationType.ApiKey);
    }

    internal void EnsureJwtBearerOptionsIsEnabled()
    {
        if (JwtBearerOptions == null)
        {
            JwtBearerOptions = new JobMasterJwtBearerOptions();
        }

        AuthenticationTypesSupported.Add(JobMasterApiAuthenticationType.JwtBearer);
    }
    
    /// <summary>
    /// Includes cluster IDs as metadata in the OpenAPI document.
    /// Enables discovery by other applications such as the JobMaster Dashboard or third-party integrations.
    /// </summary>
    public void IncludeClusterIdsInOpenApi()
    {
        IncludeClusterIdsInOpenApiDoc = true;
    }

    /// <summary>
    /// Serves only these clusters through the API. The app's other clusters answer 404 and aren't listed (nor shown in
    /// the dashboard). By default every cluster registered in the app is served. Calling it again adds to the list.
    /// </summary>
    /// <param name="clusterIds">IDs of clusters registered in the app (case ignored); an unknown ID fails at <c>MapJobMasterApi()</c>.</param>
    /// <exception cref="InvalidOperationException"><see cref="HideClusters"/> was called too: use one or the other.</exception>
    /// <exception cref="ArgumentException">No ID, or a null or empty one.</exception>
    public void ExposeClusters(params string[] clusterIds)
    {
        AddClusterIds(exposedClusterIds, hiddenClusterIds, clusterIds);
    }

    /// <summary>
    /// Doesn't serve these clusters through the API: they answer 404 and aren't listed (nor shown in the dashboard).
    /// The app's other clusters are served. Calling it again adds to the list.
    /// </summary>
    /// <param name="clusterIds">IDs of clusters registered in the app (case ignored); an unknown ID fails at <c>MapJobMasterApi()</c>.</param>
    /// <exception cref="InvalidOperationException"><see cref="ExposeClusters"/> was called too: use one or the other.</exception>
    /// <exception cref="ArgumentException">No ID, or a null or empty one.</exception>
    public void HideClusters(params string[] clusterIds)
    {
        AddClusterIds(hiddenClusterIds, exposedClusterIds, clusterIds);
    }

    private readonly HashSet<string> exposedClusterIds = new(StringComparer.OrdinalIgnoreCase);
    private readonly HashSet<string> hiddenClusterIds = new(StringComparer.OrdinalIgnoreCase);

    private static void AddClusterIds(HashSet<string> target, HashSet<string> other, string[] clusterIds)
    {
        if (other.Count > 0)
        {
            throw new InvalidOperationException(
                "Use either ExposeClusters(...) or HideClusters(...), not both.");
        }

        if (clusterIds == null || clusterIds.Length == 0)
        {
            throw new ArgumentException("Give at least one cluster ID.", nameof(clusterIds));
        }

        if (clusterIds.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException("A cluster ID can't be null or empty.", nameof(clusterIds));
        }

        foreach (var clusterId in clusterIds)
        {
            target.Add(clusterId);
        }
    }

    /// <summary>Whether the API serves this cluster (case ignored).</summary>
    internal bool IsClusterExposed(string clusterId)
    {
        if (exposedClusterIds.Count > 0)
        {
            return exposedClusterIds.Contains(clusterId);
        }

        return !hiddenClusterIds.Contains(clusterId);
    }

    /// <summary>The IDs given to <see cref="ExposeClusters"/> or <see cref="HideClusters"/>.</summary>
    internal IReadOnlyCollection<string> ListedClusterIds =>
        exposedClusterIds.Count > 0 ? exposedClusterIds : hiddenClusterIds;

    internal bool IncludeClusterIdsInOpenApiDoc { get; private set; }
    internal Type? JobMasterIdentityProviderType { get; set; }
    internal Type? JobMasterAuthorizationProviderType { get; set; }
    /// <summary>When <c>true</c>, API access is logged to the cluster's structured logger.</summary>
    public bool EnableLogging { get; set; }
}