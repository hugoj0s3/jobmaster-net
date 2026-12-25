using System.Collections.Concurrent;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Models;
namespace JobMaster.Engine.Abstractions.Keys;

internal class JobMasterInMemoryKeys : JobMasterKeyManager
{
    // The keys only hold the cluster prefix and never change, so one instance per cluster is shared.
    private static readonly ConcurrentDictionary<string, JobMasterInMemoryKeys> ByClusterId = new();

    private JobMasterInMemoryKeys(string clusterId) : base("InMemoryCache", clusterId)
    {
    }

    public static JobMasterInMemoryKeys For(string clusterId) => ByClusterId.GetOrAdd(clusterId, id => new JobMasterInMemoryKeys(id));

    public string AgentConnections => CreateKey("AgentConnections");

    public string AllBuckets() => CreateKey("AllBuckets");
    
    public string AllAgentsWorkers() => CreateKey("AllAgentsWorkers");
    
    public string MasterConfiguration() => CreateKey("MasterConfiguration");

    public string AllHosts() => CreateKey("AllHosts");

    public string Signals(SignalType type) => CreateKey($"{type}Signals");
}