using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Engine.Abstractions;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

namespace JobMaster.Engine.Background.Runners.BucketLifeCycleControl;

/// <summary>
/// Reassigns Lost buckets to alive workers within the same agent connection.
/// Queries all Lost buckets, finds alive workers in matching agent connections, and
/// calls <c>ReadyToDrain</c> on each eligible bucket. Drain-mode workers are preferred
/// (with a weighted probability) to consolidate drain activity. A per-bucket distributed
/// lock prevents concurrent reassignment across coordinator workers.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class AssignedLostBucketsRunner : JobMasterRunner, IAssignedLostBucketsRunner
{
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IMasterDistributedLockerService masterDistributedLockerService;
    private readonly IMasterAgentWorkersService masterAgentWorkersService;
    private readonly JobMasterLockKeys lockKeys;
    
    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromMinutes(1);
        
    public AssignedLostBucketsRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : 
        base(backgroundAgentWorker)
    {
        lockKeys = JobMasterLockKeys.For(this.BackgroundAgentWorker.ClusterConnConfig.ClusterId);
        masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        masterDistributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        masterAgentWorkersService = backgroundAgentWorker.GetClusterAwareService<IMasterAgentWorkersService>();
    }
    
    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (BackgroundAgentWorker.GracefulStopRequested)
        {
            return OnTickResult.Skipped(this);
        }

        var lockToken = masterDistributedLockerService.TryLock(lockKeys.BucketRunnerLock(), TimeSpan.FromMinutes(2.5));
        if (lockToken == null)
        {
            return OnTickResult.Locked(this);
        }

        try
        {
            var buckets = await masterBucketsService.QueryAllFreshAsync(BucketRecordStatus.Lost);
            var lostBuckets = buckets.Where(b => b.Status == BucketRecordStatus.Lost);

            var workers = await masterAgentWorkersService.QueryWorkersAsync(useCache: false);
            // A stopping worker would mark the bucket Lost again when it stops: leave it out.
            var workersAlive = workers.Where(x => x.IsAlive() && x.StoppingSince == null).ToList();
            var bucketsWithoutWorker = new List<BucketRecord>();

            foreach (var bucket in lostBuckets)
            {
                ct.ThrowIfCancellationRequested();

                var bucketLockToken = masterDistributedLockerService.TryLock(lockKeys.BucketLock(bucket.Id), TimeSpan.FromSeconds(10));
                if (bucketLockToken == null)
                {
                    continue;
                }

                try
                {
                    if (bucket.BucketType == BucketRecordType.Fallback)
                    {
                        // Draining exists to protect two things: save-pending jobs (at risk of being
                        // lost if not yet durably queued) and jobs reserved for execution (fast
                        // recovery back to master). A fallback bucket only ever receives jobs via the
                        // direct-dispatch path (never save-pending), and only activates when a user
                        // misconfigured a lane/priority so no real bucket ever matches — an exceptional,
                        // mistake-driven case, not routine operation. So there's nothing at risk here:
                        // no real worker can ever own the reserved fallback connection anyway (see
                        // JobMasterRuntime.ValidateClusterDefinitions), meaning this bucket can never be drained the
                        // normal way. It's fine for its jobs to recover more slowly via the deadline
                        // runner instead — send it straight to ReadyToDelete.
                        if (bucket.ReadyToDelete())
                        {
                            Logger.Info($"Lost fallback bucket {bucket.Id} has no assignable worker — marking ready to delete", JobMasterLogCategory.Bucket, bucket.Id);
                            await masterBucketsService.UpdateAsync(bucket);
                        }

                        continue;
                    }

                    var workerToSelect = workersAlive
                        .Where(x => x.Mode.IsFullOr(AgentWorkerMode.Drain)) // Only drain and full workers can be assigned to lost buckets.
                        .Where(x => x.AgentConnectionId == bucket.AgentConnectionId)
                        .ToList();

                    if (!workerToSelect.Any())
                    {
                        bucketsWithoutWorker.Add(bucket);
                        continue;
                    }

                    if (workerToSelect.Any(x => x.Mode == AgentWorkerRecordMode.Drain) && JobMasterRandomUtil.GetBoolean(0.75))
                    {
                        workerToSelect = workerToSelect.Where(x => x.Mode == AgentWorkerRecordMode.Drain).ToList();
                    }

                    var worker = workerToSelect.Random()!;

                    if (bucket.ReadyToDrain(worker.Id))
                    {
                        Logger.Info($"Bucket {bucket.Id} is ready to drain", JobMasterLogCategory.Bucket, bucket.Id);
                        await masterBucketsService.UpdateAsync(bucket);
                    }
                }
                finally
                {
                    masterDistributedLockerService.ReleaseLock(lockKeys.BucketLock(bucket.Id), bucketLockToken);
                }
            }

            // One line per agent connection; the bucket Lost the longest decides the level. A restart or deploy (or a
            // test stopping every worker) stays within the grace period, so only Warns.
            foreach (var connectionBuckets in bucketsWithoutWorker.GroupBy(b => b.AgentConnectionId))
            {
                var lostSince = connectionBuckets.Min(b => b.LastStatusChangeAt);
                var message = $"No Full or Drain worker alive for agent connection {connectionBuckets.Key}: " +
                              $"{connectionBuckets.Count()} Lost bucket(s) waiting, the oldest since {lostSince:O}.";

                if (DateTime.UtcNow - lostSince < JobMasterConstants.LostBucketNoWorkerGracePeriod)
                {
                    Logger.Warn(message, JobMasterLogCategory.Bucket);
                }
                else
                {
                    Logger.Critical(message, JobMasterLogCategory.Bucket);
                }
            }
        }
        finally
        {
            masterDistributedLockerService.ReleaseLock(lockKeys.BucketRunnerLock(), lockToken);
        }

        return OnTickResult.Success(this);
    }

    public override TimeSpan WarmUpInterval => TimeSpan.FromSeconds(10);
}