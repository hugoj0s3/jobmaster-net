namespace JobMaster.Dashboard;

/// <summary>
/// Keeps the credentials of signed-in users. Implement it to use your own storage, and register it with
/// <see cref="JobMaster.Dashboard.IJobMasterDashboardAuthRetentionSelector.UseCustom{T}"/>.
/// </summary>
/// <remarks>The credentials arrive unencrypted. Encrypt them if your storage can be read by others.</remarks>
public interface IJobMasterAuthRetentionStorage
{
    /// <summary>
    /// Saves the credentials, replacing any already saved under the same session and key. Delete them after
    /// <see cref="RetainedCredential.ExpiresAt"/>: signing out only removes the session cookie from the browser.
    /// </summary>
    /// <param name="sessionId">ID of the browser's session.</param>
    /// <param name="authKey">Name of the entry within the session.</param>
    /// <param name="credentials">The credentials to save.</param>
    Task StoreAsync(string sessionId, string authKey, RetainedCredential credentials);

    /// <summary>Returns the saved credentials, or <c>null</c> if there are none or they expired.</summary>
    Task<RetainedCredential?> GetAsync(string sessionId, string authKey);

    /// <summary>Deletes the saved credentials. Does nothing if there are none.</summary>
    Task RemoveAsync(string sessionId, string authKey);
}
