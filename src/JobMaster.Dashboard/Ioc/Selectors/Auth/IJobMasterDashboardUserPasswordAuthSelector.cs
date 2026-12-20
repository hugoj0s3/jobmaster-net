namespace JobMaster.Dashboard;

/// <summary>Configures sign-in with a username and password.</summary>
public interface IJobMasterDashboardUserPasswordAuthSelector : IJobMasterDashboardAuthProviderSelector<IJobMasterDashboardUserPasswordAuthSelector>
{
    /// <summary>
    /// Sets the HTTP header that carries the username. Defaults to <c>X-User-Name</c>. Must match the API's setting.
    /// </summary>
    IJobMasterDashboardUserPasswordAuthSelector WithUserHeaderName(string headerName);

    /// <summary>
    /// Sets the HTTP header that carries the password. Defaults to <c>X-Password</c>. Must match the API's setting.
    /// </summary>
    IJobMasterDashboardUserPasswordAuthSelector WithPasswordHeaderName(string headerName);
}
