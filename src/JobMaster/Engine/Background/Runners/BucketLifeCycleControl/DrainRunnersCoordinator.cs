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
using JobMaster.Engine.Background.Runners.DrainRunners;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

namespace JobMaster.Engine.Background.Runners.BucketLifeCycleControl;

/// <summary>
/// Coordinates the lifecycle of drain runners for this worker.
/// On each tick, stops drain and ready-to-delete runners whose bucket is no longer
/// in a <c>Draining</c> or <c>ReadyToDrain</c> state, then creates new runner sets
/// (save-pending jobs, processing jobs, save-pending recurring schedules, ready-to-delete)
/// for any <c>ReadyToDrain</c> bucket owned by the current worker. Transitions the bucket
/// to <c>Draining</c> and starts all runners atomically under a per-bucket distributed lock.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class DrainRunnersCoordinator : JobMasterRunner, IDrainRunnersCoordinator
{
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IMasterDistributedLockerService masterDistributedLockerService;
    private JobMasterLockKeys lockKeys;

    public DrainRunnersCoordinator(IJobMasterBackgroundAgentWorker backgroundAgentWorker) :
        base(backgroundAgentWorker)
    {
        masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        masterDistributedLockerService = backgroundAgentWorker.GetClusterAwareService<IMasterDistributedLockerService>();
        lockKeys = new JobMasterLockKeys(this.BackgroundAgentWorker.ClusterConnConfig.ClusterId);
    }
    
    // No BucketRunnerLock needed at this level: cleanup/recovery only touch runners this worker
    // already owns, so there's nothing for another worker to race against. Locking only kicks in
    // inside CreateDrainRunners, where a bucket is claimed and transitioned to Draining.
    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (BackgroundAgentWorker.GracefulStopRequested)
        {
            return OnTickResult.Skipped(this);
        }
        
        await CleanupDrainRunnersAsync(ct);
        await CreateDrainRunners(ct);
        await RecoverDrainRunnersAsync(ct);

        return OnTickResult.Success(this);
    }

    private async Task CleanupDrainRunnersAsync(CancellationToken ct)
    {
        var runnersToEvaluate = BackgroundAgentWorker.Runners
            .Where(r => r is IDrainSavePendingJobsRunner
                or IDrainProcessingJobsRunner
                or IDrainSavePendingRecurringScheduleRunner
                or IMarkBucketReadyToDeleteRunner)
            .Cast<IBucketRunner>()
            .Where(r => !string.IsNullOrEmpty(r.BucketId))
            .ToList();

        foreach (var runner in runnersToEvaluate)
        {
            ct.ThrowIfCancellationRequested();

            var bucketId = runner.BucketId!;
            var bucket = masterBucketsService.Get(bucketId, JobMasterConstants.BucketFastAllowDiscrepancy);
            if (bucket == null || (bucket.Status != BucketRecordStatus.Draining && bucket.Status != BucketRecordStatus.ReadyToDrain))
            {
                await BackgroundAgentWorker.StopRunnerAsync(runner);
            }
        }
    }

    private async Task CreateDrainRunners(CancellationToken ct)
    {
        var readyToDrainBuckets = await masterBucketsService.QueryAllNoCacheAsync(BucketRecordStatus.ReadyToDrain);

        var bucketToDrain = readyToDrainBuckets
            .Where(b => b.Status == BucketRecordStatus.ReadyToDrain)
            .Where(b => b.AgentWorkerId == BackgroundAgentWorker.AgentWorkerId)
            .ToList();

        var running = new DrainRunnersSnapshot(BackgroundAgentWorker.Runners);

        foreach (var bucket in bucketToDrain)
        {
            ct.ThrowIfCancellationRequested();

            if (BackgroundAgentWorker.GracefulStopRequested)
            {
                break;
            }

            var bucketLockToken = masterDistributedLockerService.TryLock(lockKeys.BucketLock(bucket.Id), TimeSpan.FromSeconds(10));
            if (bucketLockToken == null)
            {
                continue;
            }

            try
            {
                if (!bucket.MarkAsDraining(BackgroundAgentWorker.AgentWorkerId))
                {
                    continue;
                }

                await StartMissingRunnersAsync(running, bucket);

                await masterBucketsService.UpdateAsync(bucket);
                Logger.Info($"Bucket {bucket.Id} is draining", JobMasterLogCategory.Bucket, bucket.Id);
            }
            finally
            {
                masterDistributedLockerService.ReleaseLock(lockKeys.BucketLock(bucket.Id), bucketLockToken);
            }
        }
    }

    private async Task RecoverDrainRunnersAsync(CancellationToken ct)
    {
        var drainingBuckets = await masterBucketsService.QueryAllNoCacheAsync(BucketRecordStatus.Draining);

        var bucketsToRecover = drainingBuckets
            .Where(b => b.Status == BucketRecordStatus.Draining)
            .Where(b => b.AgentWorkerId == BackgroundAgentWorker.AgentWorkerId)
            .ToList();

        var running = new DrainRunnersSnapshot(BackgroundAgentWorker.Runners);

        foreach (var bucket in bucketsToRecover)
        {
            ct.ThrowIfCancellationRequested();

            if (BackgroundAgentWorker.GracefulStopRequested)
            {
                break;
            }

            var missing = running.MissingFor(bucket.Id);
            if (!missing.Any())
            {
                continue;
            }

            Logger.Warn($"Draining bucket {bucket.Id} has missing runners: {string.Join(", ", missing.Select(t => t.Name))}. Recovering.", JobMasterLogCategory.Bucket, bucket.Id);

            await StartMissingRunnersAsync(running, bucket);
        }
    }

    private async Task StartMissingRunnersAsync(DrainRunnersSnapshot running, BucketRecord bucket)
    {
        var missing = running.MissingFor(bucket.Id);

        if (missing.Contains(typeof(IDrainSavePendingJobsRunner)))
            await BackgroundAgentWorker.StartBucketRunnerAsync<IDrainSavePendingJobsRunner>(bucket);

        if (missing.Contains(typeof(IDrainProcessingJobsRunner)))
            await BackgroundAgentWorker.StartBucketRunnerAsync<IDrainProcessingJobsRunner>(bucket);

        if (missing.Contains(typeof(IDrainSavePendingRecurringScheduleRunner)))
            await BackgroundAgentWorker.StartBucketRunnerAsync<IDrainSavePendingRecurringScheduleRunner>(bucket);

        if (missing.Contains(typeof(IMarkBucketReadyToDeleteRunner)))
            await BackgroundAgentWorker.StartBucketRunnerAsync<IMarkBucketReadyToDeleteRunner>(bucket);
    }

    /// <summary>The drain runners the worker had when the tick started, by role.</summary>
    private sealed class DrainRunnersSnapshot
    {
        private static readonly Type[] Roles =
        {
            typeof(IDrainSavePendingJobsRunner),
            typeof(IDrainProcessingJobsRunner),
            typeof(IDrainSavePendingRecurringScheduleRunner),
            typeof(IMarkBucketReadyToDeleteRunner),
        };

        private readonly IList<IBucketRunner> runners;

        public DrainRunnersSnapshot(IEnumerable<IJobMasterRunner> running)
        {
            runners = running.OfType<IBucketRunner>().ToList();
        }

        public IList<Type> MissingFor(string bucketId) =>
            Roles.Where(role => !runners.Any(r => r.BucketId == bucketId && role.IsInstanceOfType(r))).ToList();
    }

    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromMinutes(1);
    
    public override TimeSpan WarmUpInterval => TimeSpan.FromSeconds(10);
}
