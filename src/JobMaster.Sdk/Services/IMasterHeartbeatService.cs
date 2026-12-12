using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

public interface IMasterHeartbeatService : IJobMasterClusterAwareService
{
    void Heartbeat(ResourceHeartbeatType type, string resourceId);
    DateTime? GetLastHeartbeat(ResourceHeartbeatType type, string resourceId);
    IDictionary<string, DateTime?> GetLastHeartbeats(ResourceHeartbeatType type, IList<string> resourceIds);
}
