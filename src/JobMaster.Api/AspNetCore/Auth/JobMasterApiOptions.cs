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
    /// Sets the groups of endpoints that change things (see <see cref="JobMasterApiActions"/>) for every cluster
    /// without its own (<see cref="SetClusterActions"/>). Default: <see cref="JobMasterApiActions.ReadOnly"/>, no
    /// group. Calling it again replaces the value. Every caller the API authorizes can use them; to allow them only to
    /// some, use a custom authorization provider (<see cref="UseCustomizeJobMasterAuthorizationProvider{T}"/>), which
    /// gets the request.
    /// </summary>
    /// <example><c>options.SetActions(JobMasterApiActions.Jobs | JobMasterApiActions.Workers);</c></example>
    public void SetActions(JobMasterApiActions actions)
    {
        Actions = actions;
    }

    /// <summary>
    /// Sets the groups of endpoints that change things for one cluster. For that cluster it wins over
    /// <see cref="SetActions"/>, whatever the order of the calls. Calling it again for the same cluster replaces the
    /// value.
    /// </summary>
    /// <param name="clusterId">A cluster registered in the app (case ignored); an unknown ID fails at <c>MapJobMasterApi()</c>.</param>
    /// <param name="actions">The cluster's groups; <see cref="JobMasterApiActions.ReadOnly"/> for none.</param>
    /// <example><c>options.SetClusterActions("billing", JobMasterApiActions.ReadOnly);</c></example>
    /// <exception cref="ArgumentException">The ID is null or empty.</exception>
    /// <exception cref="InvalidOperationException">The cluster was disabled with <see cref="DisableCluster"/>.</exception>
    public void SetClusterActions(string clusterId, JobMasterApiActions actions)
    {
        EnsureClusterId(clusterId);
        if (disabledClusterIds.Contains(clusterId))
        {
            throw new InvalidOperationException(
                $"Cluster '{clusterId}' is disabled in the API (DisableCluster), so it has no actions to set.");
        }

        clusterActions[clusterId] = actions;
    }

    /// <summary>
    /// Doesn't serve this cluster through the API: it answers 404 and isn't listed (nor shown in the dashboard). For an
    /// app that also runs or adds jobs on clusters the API shouldn't show. By default every cluster registered in the
    /// app is served.
    /// </summary>
    /// <param name="clusterId">A cluster registered in the app (case ignored); an unknown ID fails at <c>MapJobMasterApi()</c>.</param>
    /// <exception cref="ArgumentException">The ID is null or empty.</exception>
    /// <exception cref="InvalidOperationException">The cluster has actions set with <see cref="SetClusterActions"/>.</exception>
    public void DisableCluster(string clusterId)
    {
        EnsureClusterId(clusterId);
        if (clusterActions.ContainsKey(clusterId))
        {
            throw new InvalidOperationException(
                $"Cluster '{clusterId}' has actions set (SetClusterActions), so it can't be disabled in the API.");
        }

        disabledClusterIds.Add(clusterId);
    }

    private readonly Dictionary<string, JobMasterApiActions> clusterActions = new(StringComparer.OrdinalIgnoreCase);
    private readonly HashSet<string> disabledClusterIds = new(StringComparer.OrdinalIgnoreCase);

    private static void EnsureClusterId(string clusterId)
    {
        if (string.IsNullOrWhiteSpace(clusterId))
        {
            throw new ArgumentException("A cluster ID can't be null or empty.", nameof(clusterId));
        }
    }

    /// <summary>Whether the API serves this cluster (case ignored).</summary>
    internal bool IsClusterServed(string clusterId)
    {
        return !disabledClusterIds.Contains(clusterId);
    }

    /// <summary>The cluster's own groups, or else the ones from <see cref="SetActions"/>.</summary>
    internal JobMasterApiActions GetClusterActions(string clusterId)
    {
        if (clusterActions.TryGetValue(clusterId, out var own))
        {
            return own;
        }

        return Actions;
    }

    /// <summary>Whether the cluster has every group in <paramref name="actions"/>.</summary>
    internal bool AreClusterActionsEnabled(string clusterId, JobMasterApiActions actions)
    {
        var clusterGroups = GetClusterActions(clusterId);
        return (clusterGroups & actions) == actions;
    }

    /// <summary>Whether any cluster may have every group in <paramref name="actions"/>: their routes are mapped.</summary>
    internal bool AreActionsEnabledForAnyCluster(JobMasterApiActions actions)
    {
        var forAll = (Actions & actions) == actions;
        var forOne = clusterActions.Values.Any(own => (own & actions) == actions);
        return forAll || forOne;
    }

    /// <summary>The IDs given to <see cref="SetClusterActions"/> or <see cref="DisableCluster"/>.</summary>
    internal IReadOnlyCollection<string> ListedClusterIds => clusterActions.Keys.Concat(disabledClusterIds).ToList();

    internal JobMasterApiActions Actions { get; private set; } = JobMasterApiActions.ReadOnly;


    internal bool IncludeClusterIdsInOpenApiDoc { get; private set; }
    internal Type? JobMasterIdentityProviderType { get; set; }
    internal Type? JobMasterAuthorizationProviderType { get; set; }
    /// <summary>When <c>true</c>, API access is logged to the cluster's structured logger.</summary>
    public bool EnableLogging { get; set; }
}