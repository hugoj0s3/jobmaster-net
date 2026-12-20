using System;
using JobMaster.Dashboard.AuthRetention;
using JobMaster.Dashboard.Configuration;

namespace JobMaster.Dashboard;

/// <summary>Configures how a user's sign-in is kept when the page is refreshed.</summary>
public interface IJobMasterDashboardAuthRetentionSelector
{
    /// <summary>
    /// Sets where credentials are kept. Defaults to <see cref="DashboardAuthRetentionType.NoRetention"/>. For your own
    /// storage, call <see cref="UseCustom{T}"/> instead.
    /// </summary>
    IJobMasterDashboardAuthRetentionSelector SetAuthRetentionType(DashboardAuthRetentionType type);

    /// <summary>
    /// Sets how long credentials are kept on the server after the user signs in. Defaults to 30 minutes. After that, the
    /// user has to sign in again the next time the page is loaded. Not used by
    /// <see cref="DashboardAuthRetentionType.ClientSideSessionStorage"/>.
    /// </summary>
    IJobMasterDashboardAuthRetentionSelector WithDefaultCredentialsExpiry(TimeSpan expiry);

    /// <summary>
    /// Keeps credentials in your own storage. <typeparamref name="T"/> is registered as a singleton.
    /// Replaces <see cref="SetAuthRetentionType"/>: whichever is called last is used.
    /// </summary>
    IJobMasterDashboardAuthRetentionSelector UseCustom<T>() where T : class, IJobMasterAuthRetentionStorage;
}
