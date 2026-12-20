namespace JobMaster.Dashboard;

/// <summary>Configures sign-in with an API key.</summary>
public interface IJobMasterDashboardApiKeyAuthSelector : IJobMasterDashboardAuthProviderSelector<IJobMasterDashboardApiKeyAuthSelector>
{
    /// <summary>
    /// Sets the HTTP header that carries the API key. Defaults to <c>X-Api-Key</c>. Must match the API's setting.
    /// </summary>
    IJobMasterDashboardApiKeyAuthSelector WithHeaderName(string headerName);
}
