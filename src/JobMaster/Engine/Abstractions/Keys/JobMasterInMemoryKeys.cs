using JobMaster.Sdk.Keys;
namespace JobMaster.Engine.Abstractions.Keys;

internal class JobMasterInMemoryKeys : JobMasterKeyManager
{
    public JobMasterInMemoryKeys(string clusterId) : base("InMemoryCache", clusterId)
    {
    }

    public string AgentConnections => CreateKey("AgentConnections");

    public string AllBuckets() => CreateKey("AllBuckets");
    public string Bucket(string id) => CreateKey($"Bucket:{id}");
    
    public string AllAgentsWorkers() => CreateKey("AllAgentsWorkers");
    
    public string MasterConfiguration() => CreateKey("MasterConfiguration");

    public string AllHosts() => CreateKey("AllHosts");
}