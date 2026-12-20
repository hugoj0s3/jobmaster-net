namespace JobMaster.Dashboard;

/// <summary>
/// Keeps an OAuth login in progress while the user is at the provider's page. Implement it to use your own storage, and
/// register it with <see cref="JobMaster.Dashboard.IJobMasterDashboardOAuthSelector.UseCustomStorage{T}"/>.
/// </summary>
public interface IJobMasterOAuthFlowStateStorage
{
    /// <summary>
    /// Saves <paramref name="state"/> for a short time (the built-in storages use 10 minutes) and returns the value to put
    /// in the browser's cookie, usually an ID to find it again.
    /// </summary>
    Task<string> BeginAsync(OAuthFlowState state);

    /// <summary>
    /// Returns the login saved by <see cref="BeginAsync"/>, or <c>null</c> if it's missing, invalid or expired. Delete it
    /// when you return it, so it can't be used twice.
    /// </summary>
    /// <param name="cookieValue">The value <see cref="BeginAsync"/> returned.</param>
    Task<OAuthFlowState?> ConsumeAsync(string cookieValue);
}
