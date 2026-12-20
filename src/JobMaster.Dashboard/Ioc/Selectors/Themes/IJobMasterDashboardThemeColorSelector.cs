namespace JobMaster.Dashboard;

/// <summary>
/// Changes a theme's colors. Anything you don't set keeps the built-in theme's color. Every value accepts any CSS color,
/// such as <c>"#3b82f6"</c> or <c>"oklch(55% 0.18 264)"</c>.
/// </summary>
public interface IJobMasterDashboardThemeColorSelector<out TReturn>
{
    /// <summary>Sets the colors of the logo and the browser tab's icon. Defaults to the primary colors.</summary>
    /// <inheritdoc cref="Primary" path="/param"/>
    TReturn Logo(string color, string? content = null);

    /// <summary>Sets the main color, used for primary buttons and highlights.</summary>
    /// <param name="color">The color.</param>
    /// <param name="content">Color of the text and icons shown on top of it.</param>
    TReturn Primary(string color, string? content = null);

    /// <summary>Sets the secondary color.</summary>
    /// <inheritdoc cref="Primary" path="/param"/>
    TReturn Secondary(string color, string? content = null);

    /// <summary>Sets the accent color.</summary>
    /// <inheritdoc cref="Primary" path="/param"/>
    TReturn Accent(string color, string? content = null);

    /// <summary>Sets the neutral color.</summary>
    /// <inheritdoc cref="Primary" path="/param"/>
    TReturn Neutral(string color, string? content = null);

    /// <summary>Sets the colors of the page itself.</summary>
    /// <param name="base100">Main background.</param>
    /// <param name="base200">Background of areas that stand out from the main one.</param>
    /// <param name="base300">Borders and stronger backgrounds.</param>
    /// <param name="baseContent">Text color.</param>
    TReturn BaseColors(string? base100 = null, string? base200 = null, string? base300 = null, string? baseContent = null);

    /// <summary>Sets the color of informational messages and states.</summary>
    /// <inheritdoc cref="Primary" path="/param"/>
    TReturn Info(string color, string? content = null);

    /// <summary>Sets the color of success messages and states.</summary>
    /// <inheritdoc cref="Primary" path="/param"/>
    TReturn Success(string color, string? content = null);

    /// <summary>Sets the color of warning messages and states.</summary>
    /// <inheritdoc cref="Primary" path="/param"/>
    TReturn Warning(string color, string? content = null);

    /// <summary>Sets the color of error messages and states.</summary>
    /// <inheritdoc cref="Primary" path="/param"/>
    TReturn Error(string color, string? content = null);
}
