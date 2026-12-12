using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

public interface IMasterHostService : IJobMasterClusterAwareService
{
    /// <summary>Registers the current process as a new host and returns it.</summary>
    Task<HostRecord> RegisterNewHostAsync();

    Task UpdateStatsAsync(string hostId);

    Task DeleteHostsAsync(IList<string> hostIds);

    Task<IList<HostRecord>> QueryAllAsync();
}
