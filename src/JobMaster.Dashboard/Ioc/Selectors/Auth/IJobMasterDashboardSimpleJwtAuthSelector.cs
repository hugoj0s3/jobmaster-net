namespace JobMaster.Dashboard;

/// <summary>Configures sign-in by pasting a JWT.</summary>
public interface IJobMasterDashboardSimpleJwtAuthSelector : IJobMasterDashboardAuthProviderSelector<IJobMasterDashboardSimpleJwtAuthSelector>
{
    /// <summary>
    /// Sets the HTTP header that carries the token. Defaults to <c>Authorization</c>.
    /// </summary>
    IJobMasterDashboardSimpleJwtAuthSelector WithHeaderName(string headerName);

    /// <summary>
    /// Sets the scheme written before the token. Defaults to <c>Bearer</c>.
    /// </summary>
    IJobMasterDashboardSimpleJwtAuthSelector WithScheme(string scheme);
}
