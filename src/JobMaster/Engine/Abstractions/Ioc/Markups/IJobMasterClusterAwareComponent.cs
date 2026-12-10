using JobMaster.Engine.Abstractions.Config;

namespace JobMaster.Engine.Abstractions.Ioc.Markups;

internal interface IJobMasterClusterAwareComponent
{ 
    JobMasterClusterConnectionConfig ClusterConnConfig { get; }
}