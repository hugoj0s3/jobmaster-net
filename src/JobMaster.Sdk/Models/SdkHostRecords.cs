using JobMaster.Sdk;

namespace JobMaster.Sdk.Models;

/// <summary>Checks for a <see cref="HostRecord"/>.</summary>
public static class SdkHostRecords
{
    public static bool IsAlive(this HostRecord host)
        => host.LastHeartbeat > DateTime.UtcNow - JobMasterConstants.ResourceAliveThreshold;

    public static HostIdRecord GetHostId(this HostRecord host) => HostIdRecord.Recover(host.HostDisplayName, host.Id);
}
