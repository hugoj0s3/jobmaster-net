namespace JobMaster.Dashboard;

/// <summary>Options shared by every login method.</summary>
public interface IJobMasterDashboardAuthProviderSelector<out TReturn>
{
    /// <summary>
    /// Sets the name shown on the login screen: the tab's label, or the button's text for an OAuth provider.
    /// Tabs only appear when there is more than one login method.
    /// </summary>
    TReturn WithDisplayName(string displayName);
}
