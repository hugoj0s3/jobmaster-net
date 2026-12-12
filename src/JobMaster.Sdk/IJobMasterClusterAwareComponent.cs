namespace JobMaster.Sdk;

/// <summary>A component bound to one cluster, such as a service, a runner or a dispatcher.</summary>
public interface IJobMasterClusterAwareComponent
{
    /// <summary>The cluster this component works for, and its master storage.</summary>
    IClusterConnectionConfig ClusterConnConfig { get; }
}
