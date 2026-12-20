namespace JobMaster.Dashboard;

/// <summary>Options available for every theme.</summary>
public interface IJobMasterDashboardThemeBaseSelector
{
    /// <summary>
    /// Makes this the theme of the given clusters. Same as calling <see cref="DefaultForClusterId"/> for each one.
    /// </summary>
    IJobMasterDashboardThemeSelector DefaultForClusterIds(params string[] clusterIds);

    /// <summary>
    /// Makes this the theme of a cluster. Users can still pick another one, which lasts until they close the browser tab.
    /// </summary>
    /// <param name="clusterId">
    /// A cluster already added with <see cref="IJobMasterDashboardBuilder.ConfigCluster"/>. Any other ID is ignored,
    /// including clusters that only come from <see cref="IJobMasterDashboardBuilder.FromOpenApiJson"/>.
    /// </param>
    IJobMasterDashboardThemeSelector DefaultForClusterId(string clusterId);

    /// <summary>
    /// Makes this the primary theme, replacing the current one. See
    /// <see cref="IJobMasterDashboardBuilder.AddPrimaryTheme"/>.
    /// </summary>
    IJobMasterDashboardPrimaryThemeSelector MakePrimary();
}

/// <summary>Configures a theme added with <see cref="IJobMasterDashboardBuilder.AddTheme"/>.</summary>
public interface IJobMasterDashboardThemeSelector :
    IJobMasterDashboardThemeBaseSelector,
    IJobMasterDashboardThemeColorSelector<IJobMasterDashboardThemeSelector>
{

}
