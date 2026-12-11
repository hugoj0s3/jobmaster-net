using JobMaster.Sdk;
namespace JobMaster.Sdk.Repositories;

/// <summary>
/// Gives a fingerprint of the storage behind an agent connection, so JobMaster can tell whether two connections point
/// at the same store.
/// </summary>
public interface IAgentRawFingerprintResolver
{
    public ValueTask<string> GiveYourFingerprintAsync(string clusterId, string agentConnectionId);

    /// <remarks>Must be called exactly once; a second call throws.</remarks>
    public void Initialize(string agentConnectionId, IProviderConnectionConfig providerConfig);

    public bool IsInitialized { get; }

    public string AgentRepoTypeId { get; }
}
