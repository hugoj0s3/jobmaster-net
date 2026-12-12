using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Models.Hosts;

/// <summary>Engine behaviour for <see cref="HostRecord"/>.</summary>
internal static class HostRecords
{
    public static HostId GetHostId(this HostRecord host) => HostId.Recover(host.HostDisplayName, host.Id);

    public static bool IsAlive(this HostRecord host)
        => host.LastHeartbeat > DateTime.UtcNow - JobMasterConstants.ResourceAliveThreshold;
}
