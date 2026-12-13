using JobMaster.Sdk;

namespace JobMaster.Engine.Abstractions.Config;

internal static class ClusterConnectionConfigExtensions
{
    /// <summary>The engine's own config behind the SDK interface; the engine creates every cluster config.</summary>
    public static JobMasterClusterConnectionConfig CastToEngineConfig(this IClusterConnectionConfig config)
        => (JobMasterClusterConnectionConfig)config;
}
