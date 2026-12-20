using Microsoft.AspNetCore.Http;

namespace JobMaster.Dashboard.Configuration;

/// <summary>
/// A user who signed in with an OAuth provider. It's passed to <c>WithTokenIssuer</c>, to create their token, and to
/// <c>OnLoginSucceeded</c>.
/// </summary>
public sealed class OAuthUserIdentity
{
    /// <summary>
    /// Key of the consent answer in <see cref="Claims"/>. Prefer <see cref="IsConsent"/> to read it.
    /// </summary>
    public const string ConsentClaimKey = "jobmaster_consent";

    /// <summary>
    /// Whether the user ticked the consent checkbox (see <c>ConfigOAuth().WithConsentText</c>). Always <c>false</c> when
    /// there is none. Check it before doing anything that needs the user's consent, such as saving their email.
    /// </summary>
    public bool IsConsent() => Claims.TryGetValue(ConsentClaimKey, out var consent) && consent == "1";

    /// <summary>
    /// Unique ID of the user across all providers: <c>{ProviderKey}:{ProviderUserId}</c>, such as <c>"github:1234"</c>.
    /// A good value for the token's <c>sub</c> claim.
    /// </summary>
    public string Subject { get; set; } = string.Empty;

    /// <summary>
    /// The provider's key, as passed to <c>AddOAuthProvider(key, ...)</c>.
    /// </summary>
    public string ProviderKey { get; set; } = string.Empty;

    /// <summary>
    /// The user's ID at the provider. It's only unique within that provider; see <see cref="Subject"/>. It's
    /// <c>"unknown"</c> if the provider's response has no ID.
    /// </summary>
    public string ProviderUserId { get; set; } = string.Empty;

    /// <summary>
    /// What the provider returned about the user. Only text, numbers and booleans are included; nested values are left
    /// out. JobMaster adds two keys: <c>"provider"</c> (same as <see cref="ProviderKey"/>) and
    /// <see cref="ConsentClaimKey"/> (<c>"1"</c> or <c>"0"</c>).
    /// </summary>
    public IDictionary<string, string> Claims { get; set; } = new Dictionary<string, string>();

    /// <summary>
    /// The request that completed the login, for example to read the user's IP address. <c>null</c> only if you create the
    /// identity yourself, such as in a test.
    /// </summary>
    public HttpContext? HttpContext { get; set; }
}
