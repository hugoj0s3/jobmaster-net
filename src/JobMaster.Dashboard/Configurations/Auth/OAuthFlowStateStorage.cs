namespace JobMaster.Dashboard.Configuration;

/// <summary>
/// Where an OAuth login in progress is kept, from when the user leaves for the provider's page until they come back.
/// What happens after the login is set by <see cref="DashboardAuthRetentionType"/>.
/// </summary>
public enum OAuthFlowStateStorage
{
    /// <summary>
    /// The default. Kept in an encrypted cookie that lasts 10 minutes, so the server stores nothing. If the dashboard runs
    /// on several instances, they must share their ASP.NET Core Data Protection keys.
    /// </summary>
    Cookie,

    /// <summary>
    /// Kept in the app's memory. Only for a single instance.
    /// </summary>
    InMemory,

    /// <summary>
    /// Kept in the app's <c>IDistributedCache</c>, which you must register. Works with several instances.
    /// </summary>
    Distributed,

    /// <summary>
    /// Your own storage. Set by <see cref="JobMaster.Dashboard.IJobMasterDashboardOAuthSelector.UseCustomStorage{T}"/>;
    /// don't select it directly, or the app fails at startup.
    /// </summary>
    Custom
}
