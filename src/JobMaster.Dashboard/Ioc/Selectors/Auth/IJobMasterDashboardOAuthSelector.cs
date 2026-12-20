using JobMaster.Dashboard.Configuration;
using JobMaster.Dashboard.OAuthFlow;

namespace JobMaster.Dashboard;

/// <summary>
/// Configures sign-in with OAuth. Add as many providers as you need with <see cref="AddOAuthProvider"/>; every other
/// option here is shared by all of them.
/// </summary>
public interface IJobMasterDashboardOAuthSelector
{
    /// <summary>
    /// Adds an OAuth provider, or updates it if <paramref name="key"/> was already added. When updating, optional values
    /// you leave out keep their current value.
    /// </summary>
    /// <remarks>
    /// Register the dashboard's callback URL with the provider exactly as
    /// <c>https://{host}{base path}/oauth-callback/</c>, for example
    /// <c>https://example.com/jm-dashboard/oauth-callback/</c>. It's built from the incoming request, so behind a reverse
    /// proxy the app must receive the original scheme and host.
    /// </remarks>
    /// <param name="key">Unique ID of the provider, such as <c>"github"</c>. Letters, digits, <c>-</c> and <c>_</c>.</param>
    /// <param name="displayName">Text of the sign-in button, such as <c>"Sign in with GitHub"</c>.</param>
    /// <param name="authorizationUrl">The provider's authorization endpoint.</param>
    /// <param name="tokenUrl">The provider's token endpoint.</param>
    /// <param name="clientId">The client ID the provider gave you.</param>
    /// <param name="clientSecret">See <see cref="IJobMasterDashboardOAuthProviderSelector.WithClientSecret"/>.</param>
    /// <param name="scopes">See <see cref="IJobMasterDashboardOAuthProviderSelector.WithScopes"/>.</param>
    /// <param name="userInfoUrl">See <see cref="IJobMasterDashboardOAuthProviderSelector.WithUserInfoUrl"/>.</param>
    /// <param name="icon">See <see cref="IJobMasterDashboardOAuthProviderSelector.WithIcon"/>.</param>
    /// <param name="backgroundColor">See <see cref="IJobMasterDashboardOAuthProviderSelector.WithBackgroundColor"/>.</param>
    /// <param name="foregroundColor">See <see cref="IJobMasterDashboardOAuthProviderSelector.WithForegroundColor"/>.</param>
    IJobMasterDashboardOAuthProviderSelector AddOAuthProvider(
        string key,
        string displayName,
        string authorizationUrl,
        string tokenUrl,
        string clientId,
        string? clientSecret = null,
        string[]? scopes = null,
        string? userInfoUrl = null,
        string? icon = null,
        string? backgroundColor = null,
        string? foregroundColor = null);

    /// <summary>
    /// Sets the function that creates the JWT for a signed-in user. The dashboard sends it to the JobMaster API as a
    /// bearer token, so the API must accept it. Required when there is any OAuth provider.
    /// </summary>
    /// <remarks>
    /// To reject a user, throw <see cref="UnauthorizedAccessException"/>: its message is shown on the sign-in page.
    /// </remarks>
    IJobMasterDashboardOAuthSelector WithTokenIssuer(Func<OAuthUserIdentity, Task<string>> issuer);

    /// <summary>
    /// Sets a function to run after each successful login, for example to record it. The login waits for it to finish, but
    /// any exception it throws is ignored.
    /// </summary>
    IJobMasterDashboardOAuthSelector OnLoginSucceeded(Func<OAuthUserIdentity, Task> callback);

    /// <summary>
    /// Sets where a login in progress is kept while the user is at the provider's page. Defaults to
    /// <see cref="OAuthFlowStateStorage.Cookie"/>. For your own storage, call <see cref="UseCustomStorage{T}"/> instead.
    /// </summary>
    IJobMasterDashboardOAuthSelector WithStorage(OAuthFlowStateStorage storage);

    /// <summary>
    /// Keeps logins in progress in your own storage. <typeparamref name="T"/> is registered as a singleton.
    /// Replaces <see cref="WithStorage"/>: whichever is called last is used.
    /// </summary>
    IJobMasterDashboardOAuthSelector UseCustomStorage<T>() where T : class, IJobMasterOAuthFlowStateStorage;

    /// <summary>
    /// Sets the label of the login screen's OAuth tab, which holds the buttons of every provider. Defaults to
    /// <c>"OAuth"</c>. The tab only appears when there is another login method too.
    /// </summary>
    IJobMasterDashboardOAuthSelector WithTabLabel(string label);

    /// <summary>
    /// Asks users to tick a checkbox before they can sign in with any OAuth provider. Once a user ticks it and signs in,
    /// that browser doesn't ask again unless you change either text. Read the answer with
    /// <see cref="OAuthUserIdentity.IsConsent"/>.
    /// </summary>
    /// <param name="checkboxLabel">
    /// Text next to the checkbox. Put part of it in square brackets, such as <c>"I agree with the [terms]."</c>, to make
    /// that part the link that opens <paramref name="detailsText"/>. Only the first pair of brackets becomes a link.
    /// </param>
    /// <param name="detailsText">
    /// Longer explanation, opened from the bracketed part of the label, or from a "View details" link if there is none.
    /// </param>
    IJobMasterDashboardOAuthSelector WithConsentText(string checkboxLabel, string? detailsText = null);
}
