namespace JobMaster.Dashboard.Configuration;

/// <summary>
/// Where a user's credentials are kept after signing in, so that refreshing the page doesn't sign them out.
/// </summary>
public enum DashboardAuthRetentionType
{
    /// <summary>
    /// The default. Credentials aren't kept. The dashboard can't currently complete a sign-in with this option, so use
    /// another one if it has a login.
    /// </summary>
    NoRetention = 1,

    /// <summary>
    /// Kept in the app's memory, linked to the browser by an HttpOnly cookie. Only for a single instance; users sign in
    /// again after the app restarts.
    /// </summary>
    ServerSideInMemory = 2,

    /// <summary>
    /// Kept in the app's <c>IDistributedCache</c>, which you must register, linked to the browser by an HttpOnly cookie.
    /// Works with several instances.
    /// </summary>
    ServerSideDistributed = 3,

    /// <summary>
    /// Kept in the browser's <c>sessionStorage</c>, where any script running on the page can read them (XSS).
    /// Use it only for development or trusted internal environments.
    /// </summary>
    ClientSideSessionStorage = 4,

    /// <summary>
    /// Your own storage. Set by <see cref="JobMaster.Dashboard.IJobMasterDashboardAuthRetentionSelector.UseCustom{T}"/>;
    /// don't select it directly, or the app fails at startup.
    /// </summary>
    Custom = 5,
}
