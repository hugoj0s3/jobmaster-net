namespace JobMaster.Sdk;

/// <summary>
/// Reads a provider's options from JSON configuration (the <c>options</c> of a cluster or agent connection). The engine
/// finds implementations in loaded assemblies and creates them with their parameterless constructor.
/// </summary>
public interface IProviderOptionsBinder
{
    string RepoType { get; }

    void SetClusterOptions(IProviderConfigTarget target, IDictionary<string, object> options);

    void SetAgentOptions(IProviderConfigTarget target, IDictionary<string, object> options);
}
