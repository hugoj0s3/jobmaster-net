using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Keys;
using JobMaster.Engine.Abstractions;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

namespace JobMaster.Engine.Background.Runners.BucketLifeCycleControl;

/// <summary>
/// Permanently destroys buckets that are in the <c>ReadyToDelete</c> state and have
/// passed their <c>DeletesAt</c> timestamp. Before calling <c>DestroyAsync</c>, verifies
/// via the dispatcher that no jobs remain; if jobs are still present or <c>DeletesAt</c>
/// is null, the bucket is reverted to <c>Lost</c> for re-evaluation. A distributed lock
/// prevents concurrent destruction across coordinator workers.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class DestroyReadyToDeleteBucketsRunner : JobMasterRunner, IDestroyReadyToDeleteBucketsRunner
{
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IMasterDistributedLockerService masterDistributedLockerService;
    private readonly IAgentJobsDispatcherService agentJobsDispatcherService;
    private readonly JobMasterLockKeys lockKeys;

    protected override TimeSpan DefaultSucceedInterval => JobMasterConstants.BucketNoJobsBeforeReadyToDelete;

    public DestroyReadyToDeleteBucketsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        lockKeys = new JobMasterLockKeys(this.BackgroundAgentWorker.ClusterConnConfig.ClusterId);
        masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        masterDistributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        agentJobsDispatcherService = backgroundAgentWorker.GetClusterAwareService<IAgentJobsDispatcherService>();
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        var lockToken = masterDistributedLockerService.TryLock(lockKeys.BucketRunnerLock(), TimeSpan.FromMinutes(5));
        if (lockToken == null)
        {
            return OnTickResult.Locked(TimeSpan.FromSeconds(10));
        }

        try
        {
            var buckets = await masterBucketsService.QueryAllNoCacheAsync(BucketRecordStatus.ReadyToDelete);
            var nowUtc = DateTime.UtcNow;

            foreach (var bucket in buckets)
            {
                if (bucket.DeletesAt is null || bucket.DeletesAt.Value > nowUtc)
                {
                    continue;
                }

                var bucketLockToken = masterDistributedLockerService.TryLock(lockKeys.BucketLock(bucket.Id), TimeSpan.FromMinutes(5));
                if (bucketLockToken == null)
                {
                    continue;
                }

                try
                {
                    var freshBucket = masterBucketsService.Get(bucket.Id, JobMasterConstants.BucketFastAllowDiscrepancy);
                    if (freshBucket is null || freshBucket.Status != BucketRecordStatus.ReadyToDelete)
                    {
                        continue;
                    }

                    if (freshBucket.DeletesAt is null)
                    {
                        Logger.Error($"Bucket {freshBucket.Id} has been marked as ready to delete but has no delete time", JobMasterLogCategory.Bucket, freshBucket.Id);
                        freshBucket.MarkAsLost();
                        await masterBucketsService.UpdateAsync(freshBucket);
                        continue;
                    }
                    
                    if (!await BucketDestroyPolicy.CanBeSafelyDestroyedAsync(agentJobsDispatcherService, freshBucket))
                    {
                        Logger.Warn($"Bucket {freshBucket.Id} has been marked as ready to delete but has jobs", JobMasterLogCategory.Bucket, freshBucket.Id);
                        freshBucket.MarkAsLost();
                        await masterBucketsService.UpdateAsync(freshBucket);
                        continue;
                    }

                    if (freshBucket.DeletesAt.Value > nowUtc)
                    {
                        continue;
                    }

                    Logger.Info($"Destroying bucket {freshBucket.Id}", JobMasterLogCategory.Bucket, freshBucket.Id);
                    await masterBucketsService.DestroyAsync(freshBucket.Id);
                }
                finally
                {
                    masterDistributedLockerService.ReleaseLock(lockKeys.BucketLock(bucket.Id), bucketLockToken);
                }
            }

            return OnTickResult.Success(this);
        }
        finally
        {
            masterDistributedLockerService.ReleaseLock(lockKeys.BucketRunnerLock(), lockToken);
        }
    }

    public override TimeSpan WarmUpInterval => TimeSpan.FromSeconds(30);
}
