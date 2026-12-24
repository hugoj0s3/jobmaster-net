using JobMaster.Sdk.Services;
using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

public interface IMasterBucketsService : IJobMasterClusterAwareService
{
    Task DestroyAsync(string bucketId);

    Task<BucketRecord> CreateAsync(
        string agentConnectionId,
        string workerId,
        JobRecordPriority priority,
        BucketRecordType type = BucketRecordType.Standard);
    void Update(BucketRecord bucket);
    Task UpdateAsync(BucketRecord bucket);
    BucketRecord? SelectBucket(JobRecordPriority? jobPriority = null, string? workerLane = null);
    Task<BucketRecord?> SelectBucketAsync(JobRecordPriority? jobPriority = null, string? workerLane = null);
    BucketRecord? Get(string bucketId);
    Task<BucketRecord?> GetNoCacheAsync(string bucketId);
    Task<IList<BucketRecord>> QueryAllNoCacheAsync(BucketRecordStatus? bucketStatus = null);
    IList<BucketRecord> QueryAllNoCache(BucketRecordStatus? bucketStatus = null);

    Task<IList<BucketRecord>> QueryAsync(MasterBucketQueryCriteria criteria);
    IList<BucketRecord> Query(MasterBucketQueryCriteria criteria);

    Task<int> CountAsync(MasterBucketQueryCriteria criteria);
    int Count(MasterBucketQueryCriteria criteria);
}
