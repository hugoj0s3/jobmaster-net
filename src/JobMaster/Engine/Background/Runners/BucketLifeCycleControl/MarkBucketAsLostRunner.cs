using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Keys;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Services.Master;

namespace JobMaster.Engine.Background.Runners.BucketLifeCycleControl;

/// <summary>
/// Marks non-Lost buckets as Lost when their owning worker is dead or no longer registered.
/// Skips buckets owned by the current worker and any bucket whose worker is still alive.
/// A distributed lock prevents concurrent evaluation across coordinator workers.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class MarkBucketAsLostRunner : JobMasterRunner, IMarkBucketAsLostRunner
{
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IMasterDistributedLockerService masterDistributedLockerService;
    private readonly IMasterAgentWorkersService masterAgentWorkersService;
    private JobMasterLockKeys lockKeys;

    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromMinutes(2.5);

    public MarkBucketAsLostRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        lockKeys = new JobMasterLockKeys(this.BackgroundAgentWorker.ClusterConnConfig.ClusterId);
        masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        masterDistributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        masterAgentWorkersService = backgroundAgentWorker.GetClusterAwareService<IMasterAgentWorkersService>();
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        var lockToken = masterDistributedLockerService.TryLock(lockKeys.BucketRunnerLock(), TimeSpan.FromMinutes(2.5));
        if (lockToken == null)
        {
            return OnTickResult.Locked(TimeSpan.FromSeconds(10));
        }

        try
        {
            var buckets = await masterBucketsService.QueryAllNoCacheAsync();
            var bucketsToEvaluate = buckets.Where(
                b => b.AgentWorkerId != BackgroundAgentWorker.AgentWorkerId
                && b.Status != BucketRecordStatus.Lost
                && b.Status != BucketRecordStatus.ReadyToDelete);

            var workers = await masterAgentWorkersService.QueryWorkersAsync(useCache: false);
            var bucketsToMarkAsLost = new List<BucketRecord>();
            foreach (var bucket in bucketsToEvaluate)
            {
                ct.ThrowIfCancellationRequested();

                if (bucket.AgentWorkerId == null)
                {
                    bucketsToMarkAsLost.Add(bucket);
                    continue;
                }

                var agentWorker = workers.FirstOrDefault(x => x.Id == bucket.AgentWorkerId);
                if (agentWorker == null)
                {
                    bucketsToMarkAsLost.Add(bucket);
                    continue;
                }

                if (!agentWorker.IsAlive())
                {
                    bucketsToMarkAsLost.Add(bucket);
                }
            }

            foreach (var bucket in bucketsToMarkAsLost)
            {
                // Pass the already-fresh bucket (from QueryAllNoCacheAsync above) directly, avoiding a
                // redundant re-fetch.
                await BackgroundAgentWorker.WorkerClusterOperations.MarkBucketAsLostAsync(bucket);
            }
        }
        finally
        {
            masterDistributedLockerService.ReleaseLock(lockKeys.BucketRunnerLock(), lockToken);
        }

        return OnTickResult.Success(this);
    }

    public override TimeSpan WarmUpInterval => TimeSpan.FromSeconds(30);
}
