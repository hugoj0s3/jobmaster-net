using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IMasterBucketsService : IJobMasterClusterAwareService
{
    Task DestroyAsync(string bucketId);

    Task<BucketModel> CreateAsync(
        AgentConnectionId agentConnectionId,
        string workerId,
        JobPriority priority,
        BucketType type = BucketType.Standard);
    void Update(BucketModel model);
    Task UpdateAsync(BucketModel model);
    BucketModel? SelectBucket(TimeSpan? allowedDiscrepancy, JobPriority? jobPriority = null, string? workerLane = null);
    Task<BucketModel?> SelectBucketAsync(TimeSpan? allowedDiscrepancy, JobPriority? jobPriority = null, string? workerLane = null);
    BucketModel? Get(string bucketId, TimeSpan? allowedDiscrepancy);
    Task<BucketModel?> GetNoCacheAsync(string bucketId);
    Task<IList<BucketModel>> QueryAllNoCacheAsync(BucketStatus? bucketStatus = null);
    IList<BucketModel> QueryAllNoCache(BucketStatus? bucketStatus = null);
    
    Task<IList<BucketModel>> QueryAsync(MasterBucketQueryCriteria criteria, TimeSpan? allowedDiscrepancy = null);
    IList<BucketModel> Query(MasterBucketQueryCriteria criteria, TimeSpan? allowedDiscrepancy = null);
    
    Task<int> CountAsync(MasterBucketQueryCriteria criteria);
    int Count(MasterBucketQueryCriteria criteria);
}
