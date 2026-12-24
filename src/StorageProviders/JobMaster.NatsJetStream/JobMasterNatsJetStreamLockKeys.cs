using System.Collections.Concurrent;
using JobMaster.Sdk.Keys;

namespace JobMaster.NatsJetStream;

internal class JobMasterNatsJetStreamLockKeys : JobMasterKeyManager
{
    // The keys only hold the cluster prefix and never change, so one instance per cluster is shared.
    private static readonly ConcurrentDictionary<string, JobMasterNatsJetStreamLockKeys> ByClusterId = new();

    private JobMasterNatsJetStreamLockKeys(string clusterId) : base("Lock", clusterId)
    {
    }

    public static JobMasterNatsJetStreamLockKeys For(string clusterId) => ByClusterId.GetOrAdd(clusterId, id => new JobMasterNatsJetStreamLockKeys(id));

    protected override string BasePrefix() => NatsJetStreamConfigKey.NamespaceUniqueKey.ToString();
    
    public string MessageLock(string messageId) => CreateKey($"MessageLock:{messageId}");
}