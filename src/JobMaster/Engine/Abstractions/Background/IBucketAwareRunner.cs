using JobMaster.Sdk;

namespace JobMaster.Engine.Abstractions.Background;

internal interface IBucketAwareRunner : IJobMasterClusterAwareComponent, IJobMasterRunner
{
    string? BucketId { get; set; }
}