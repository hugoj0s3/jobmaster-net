using System.Collections.Concurrent;
using JobMaster.Sdk.Keys;
namespace JobMaster.Engine.Abstractions.Keys;

internal class JobMasterSentinelKeys : JobMasterKeyManager
{
    // The keys only hold the cluster prefix and never change, so one instance per cluster is shared.
    private static readonly ConcurrentDictionary<string, JobMasterSentinelKeys> ByClusterId = new();

    private JobMasterSentinelKeys(string clusterId) : base("Sentinel", clusterId)
    {
    }

    public static JobMasterSentinelKeys For(string clusterId) => ByClusterId.GetOrAdd(clusterId, id => new JobMasterSentinelKeys(id));
    
    public string AllBuckets() => CreateKey("AllBuckets");

    public string GetMasterConfiguration() => CreateKey("MasterConfiguration");
    
    public string AgentsAndWorkers() => CreateKey("AgentsAndWorkers");

    public string Bucket(string id) => CreateKey($"Bucket:{id}");

    public string Hosts() => CreateKey("Hosts");

    public string AgentConnections() => CreateKey("AgentConnections");
}