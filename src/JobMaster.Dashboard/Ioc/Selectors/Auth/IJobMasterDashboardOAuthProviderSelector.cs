namespace JobMaster.Dashboard;

/// <summary>
/// Configures one OAuth provider, returned by <see cref="IJobMasterDashboardOAuthSelector.AddOAuthProvider"/>.
/// You can keep chaining from here to the options shared by all providers, or to another <c>AddOAuthProvider(...)</c>.
/// </summary>
public interface IJobMasterDashboardOAuthProviderSelector
    : IJobMasterDashboardOAuthSelector, IJobMasterDashboardAuthProviderSelector<IJobMasterDashboardOAuthProviderSelector>
{
    /// <summary>
    /// Sets the client secret, for providers that require one. It's only used on the server and never sent to the browser.
    /// </summary>
    IJobMasterDashboardOAuthProviderSelector WithClientSecret(string clientSecret);

    /// <summary>
    /// Sets the scopes to request, replacing any set before. None are requested by default.
    /// </summary>
    IJobMasterDashboardOAuthProviderSelector WithScopes(params string[] scopes);

    /// <summary>
    /// Sets the URL that returns the user's profile. Needed for providers that don't return an <c>id_token</c>, such as
    /// GitHub.
    /// </summary>
    IJobMasterDashboardOAuthProviderSelector WithUserInfoUrl(string userInfoUrl);

    /// <summary>Sets the image shown on the provider's button: a URL or a data URI.</summary>
    IJobMasterDashboardOAuthProviderSelector WithIcon(string iconUrl);

    /// <summary>Sets the button's background color. Accepts any CSS color.</summary>
    IJobMasterDashboardOAuthProviderSelector WithBackgroundColor(string color);

    /// <summary>Sets the button's text color. Accepts any CSS color.</summary>
    IJobMasterDashboardOAuthProviderSelector WithForegroundColor(string color);
}
