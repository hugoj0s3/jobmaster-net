using JobMaster.Engine.Abstractions.Keys;
using NATS.Client.Core;
using JobMaster.Sdk;

namespace JobMaster.NatsJetStream;

internal static class NatsJetStreamConfigKey
{
    internal static readonly JobMasterNamespaceUniqueKey NamespaceUniqueKey = 
        new("JobMasterNatsJetStreams", "7ddc2917-8c17-4578-85e3-e76b7cb90d8f");
    
    internal static readonly string NatsAuthOptsKey = 
        "NatsAuthOpts";
    
    internal static readonly string NatsTlsOptsKey =
        "NatsTlsOpts";

    internal static readonly string StreamMaxAgeKey =
        "StreamMaxAge";

    internal static readonly string StreamNumReplicasKey =
        "StreamNumReplicas";
}