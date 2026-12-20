namespace JobMaster.Dashboard;

/// <summary>
/// An OAuth login in progress, kept by <see cref="IJobMasterOAuthFlowStateStorage"/> while the user is at the provider's
/// page.
/// </summary>
public sealed class OAuthFlowState
{
    /// <summary>The provider's key, as passed to <c>AddOAuthProvider(key, ...)</c>.</summary>
    public string ProviderKey { get; set; } = string.Empty;

    /// <summary>Random value that the provider must send back, to confirm the response belongs to this login.</summary>
    public string State { get; set; } = string.Empty;

    /// <summary>The PKCE code verifier. Keep it secret.</summary>
    public string CodeVerifier { get; set; } = string.Empty;

    /// <summary>
    /// Whether the user ticked the consent checkbox (see <c>WithConsentText</c>). Always <c>false</c> when there is none.
    /// </summary>
    public bool Consent { get; set; }
}
