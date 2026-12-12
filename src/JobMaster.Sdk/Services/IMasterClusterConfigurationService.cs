using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

public interface IMasterClusterConfigurationService : IJobMasterClusterAwareService
{
    /// <summary>The cluster's configuration (cached); the defaults when none is saved yet.</summary>
    ClusterConfigurationRecord? Get();

    /// <summary>Like <see cref="Get"/>, but reads from storage.</summary>
    ClusterConfigurationRecord? GetFresh();

    void Save(ClusterConfigurationRecord clusterConfiguration);

    bool IsSaved();
}
