using JobMaster.Sdk;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;
using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;

namespace JobMaster.Engine.Background.Runners.DrainRunners;

/// <summary>
/// Monitors a draining bucket and transitions it to <c>ReadyToDelete</c> once it has
/// been idle (no jobs in the dispatcher) for at least <c>BucketNoJobsBeforeReadyToDelete</c>.
/// Skips immediately if no bucket ID is set or the bucket is not in <c>Draining</c> status.
/// Calls <c>ReadyToDelete()</c> on the bucket model and stops itself after the transition.
/// Runs every <see cref="JobMasterRunner.SucceedInterval"/>.
/// </summary>
internal class MarkBucketReadyToDeleteRunner : BucketRunner, IMarkBucketReadyToDeleteRunner
{
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IAgentJobsDispatcherService agentJobsDispatcherService;

    private DateTime? noJobsSinceUtc;

    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromMinutes(5);

    public override TimeSpan WarmUpInterval => TimeSpan.FromSeconds(10);

    public MarkBucketReadyToDeleteRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        agentJobsDispatcherService = backgroundAgentWorker.GetClusterAwareService<IAgentJobsDispatcherService>();
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (string.IsNullOrEmpty(BucketId))
        {
            return OnTickResult.Skipped(this);
        }

        var bucket = masterBucketsService.Get(BucketId!, JobMasterConstants.BucketFastAllowDiscrepancy);
        if (bucket == null || bucket.Status != BucketRecordStatus.Draining)
        {
            return OnTickResult.Skipped(this);
        }

        var hasJobs = await agentJobsDispatcherService.HasJobsAsync(bucket.GetAgentConnectionId(), BucketId!);
        if (hasJobs)
        {
            noJobsSinceUtc = null;
            return OnTickResult.Success(this);
        }

        noJobsSinceUtc ??= DateTime.UtcNow;

        if (DateTime.UtcNow.Subtract(noJobsSinceUtc.Value) < JobMasterConstants.BucketNoJobsBeforeReadyToDelete)
        {
            return OnTickResult.Success(this);
        }

        if (bucket.ReadyToDelete())
        {
            await masterBucketsService.UpdateAsync(bucket);
        }

        // CleanupDrainRunnersAsync will stop this runner once the bucket update above lands.
        return OnTickResult.Success(this);
    }
}
