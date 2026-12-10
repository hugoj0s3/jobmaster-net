namespace JobMaster.Dashboard.Configuration;

public class PublicThemeConfig
{
    public string PrimaryThemeId { get; set; } = string.Empty;
    public IList<PublicThemeItemConfig> Themes { get; set; } = new List<PublicThemeItemConfig>();
}

