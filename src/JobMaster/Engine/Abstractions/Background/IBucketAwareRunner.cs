using JobMaster.Engine.Abstractions.Ioc.Markups;

namespace JobMaster.Engine.Abstractions.Background;

internal interface IBucketAwareRunner : IJobMasterClusterAwareComponent, IJobMasterRunner
{
    string? BucketId { get; set; }
}