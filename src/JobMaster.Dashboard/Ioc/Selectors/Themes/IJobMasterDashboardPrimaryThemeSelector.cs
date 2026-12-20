namespace JobMaster.Dashboard;

/// <summary>
/// Configures the primary theme: its colors, plus the fonts and border radii that apply to every theme.
/// </summary>
public interface IJobMasterDashboardPrimaryThemeSelector :
    IJobMasterDashboardThemeBaseSelector,
    IJobMasterDashboardThemeColorSelector<IJobMasterDashboardPrimaryThemeSelector>,
    IJobMasterDashboardFontFamilySelector<IJobMasterDashboardPrimaryThemeSelector>
{
    /// <summary>
    /// Sets how rounded corners are, as CSS lengths (e.g. <c>"0.75rem"</c>). Values you leave out don't change.
    /// </summary>
    /// <param name="box">Cards, dialogs and alerts (<c>--radius-box</c>). Defaults to <c>0.5rem</c>.</param>
    /// <param name="selector">Checkboxes, toggles and badges (<c>--radius-selector</c>). Defaults to <c>0.5rem</c>.</param>
    /// <param name="field">Buttons, inputs, dropdown lists and tabs (<c>--radius-field</c>). Defaults to <c>0.25rem</c>.</param>
    IJobMasterDashboardPrimaryThemeSelector SetBorderRadii(string? box = null, string? selector = null, string? field = null);
}
