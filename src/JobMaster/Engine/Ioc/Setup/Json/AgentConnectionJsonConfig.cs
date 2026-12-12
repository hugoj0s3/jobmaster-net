namespace JobMaster.Engine.Ioc.Setup.Json;

internal sealed class AgentConnectionJsonConfig
{
    public string? Name { get; set; }
    public string? RepoType { get; set; }

    /// <summary>The old name of <see cref="RepoType"/>; read only to reject it with a clear message.</summary>
    public string? RepositoryType { get; set; }
    public string? ConnectionString { get; set; }
    public bool? ProtectConnectionChanges { get; set; }
    public Dictionary<string, object>? ConnectionOptions { get; set; }
    public AgentProviderJsonConfig? Transport { get; set; }
    public AgentProviderJsonConfig? Execution { get; set; }
}
