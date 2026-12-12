namespace JobMaster.Sdk;

/// <summary>Base for a master repository of one cluster.</summary>
public abstract class JobMasterClusterAwareRepository : JobMasterClusterAwareComponent
{
    protected JobMasterClusterAwareRepository(IClusterConnectionConfig clusterConnConfig) : base(clusterConnConfig)
    {
    }

    /// <summary>The provider's repository type id.</summary>
    public abstract string MasterRepoTypeId { get; }
}
