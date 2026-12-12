using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Background.Runners;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

namespace JobMaster.Engine.Background.Runners.JobsExecution;

internal class PollingJobsExecutionRunner : BucketAwareRunner, IJobsExecutionRunner
{
    private DateTime lastOnBoardingRunAtUtc = DateTime.MinValue;
    private IJobsExecutionEngine? jobExecutionEngine;
    
    private readonly IWorkerClusterOperations clusterOperations;
    private readonly IMasterBucketsService masterBucketsService;
    public IJobsOnboardingSource JobsOnboardingSource { get; }

    public override TimeSpan SucceedInterval => TimeSpan.FromMilliseconds(250);
    
    private PollingJobsExecutionRunner(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker,
        IJobsOnboardingSource jobsOnboardingSource,
        IJobsExecutionEngine? jobExecutionEngine) : base(backgroundAgentWorker)
    {
        this.JobsOnboardingSource = jobsOnboardingSource ?? throw new ArgumentNullException(nameof(jobsOnboardingSource));
        this.jobExecutionEngine = jobExecutionEngine;
        this.clusterOperations = backgroundAgentWorker.WorkerClusterOperations;
        this.masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
    }

    internal static PollingJobsExecutionRunner Create(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker,
        IJobsOnboardingSource jobsOnboardingSource,
        IJobsExecutionEngine? jobExecutionEngine = null)
    {
        return new PollingJobsExecutionRunner(
            backgroundAgentWorker,
            jobsOnboardingSource,
            jobExecutionEngine);
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        
        if (string.IsNullOrEmpty(BucketId))
        {
            return await Task.FromResult(OnTickResult.Skipped(this));
        }
        
        var bucket = this.masterBucketsService.Get(BucketId!, JobMasterConstants.BucketFastAllowDiscrepancy);
        if (bucket is null)
        {
            return await Task.FromResult(OnTickResult.Skipped(this));
        }

        if (bucket.Status != BucketStatus.Active && bucket.Status != BucketStatus.Completing)
        {
            return await Task.FromResult(OnTickResult.Skipped(this));
        }

        if (jobExecutionEngine is null)
        {
            jobExecutionEngine = this.BackgroundAgentWorker.GetOrCreateEngine(StopControl, Priority, BucketId!);
        }
        
        await jobExecutionEngine.PulseAsync();
        
        
        await OnBoardingJobsAsync(ct);
        
        return await Task.FromResult(OnTickResult.Success(this));
    }

    private async Task OnBoardingJobsAsync(CancellationToken ct)
    {
        var nowUtc = DateTime.UtcNow;
        if ((nowUtc - lastOnBoardingRunAtUtc) < TimeSpan.FromSeconds(3))
        {
            return;
        }
        lastOnBoardingRunAtUtc = nowUtc;
        
        
        var countAvailability = jobExecutionEngine!.CountOnBoardingAvailability();
        if (countAvailability <= 0)
        {
            return;
        }

        if (countAvailability > this.BackgroundAgentWorker.BucketBufferSize)
        {
            countAvailability = this.BackgroundAgentWorker.BucketBufferSize;
        }
        
        var jobs = 
            await JobsOnboardingSource.PullAsync(
                countAvailability, 
                DateTime.UtcNow.Add(BackgroundAgentWorker.BucketBufferLeadTime));
        
        // Perform queue maintenance (abort timeouts, start queued) and decide if we should skip
        foreach (var job in jobs)
        {
            var result = await jobExecutionEngine.TryOnBoardingJobAsync(job, forceIfNoCapacity: true);
            logger.Debug($"JobId={job.Id.ToBase64()} OnBoardingResult={result}", JobMasterLogCategory.Job, job.Id);
            if (result == OnBoardingResult.Accepted)
            {
                continue;
            }

            if (result == OnBoardingResult.TooEarly)
            {
                job.MarkAsHeldOnMaster();
                await clusterOperations.ExecWithRetryAsync(async (o) => await o.UpdateAsync(job));
                logger.Warn($"Job is too early to onboard. JobId={job.Id.ToBase64()} NextPlanExecutionAt={job.NextPlanExecutionAt:O} Now={DateTime.UtcNow:O}", JobMasterLogCategory.Job, job.Id);
                continue;
            }
            
            if (result == OnBoardingResult.MovedToMaster)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(50), ct);
                continue;
            }

            if (result == OnBoardingResult.Cancelled)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(50), ct);
                continue;
            }
            
            logger.Error($"Unexpected OnBoardingResult. JobId={job.Id.ToBase64()} Result={result}", JobMasterLogCategory.Job, job.Id);
            job.MarkAsHeldOnMaster();
            await clusterOperations.ExecWithRetryAsync(async (o) => await o.UpdateAsync(job));
        }
    }

    public JobPriority Priority { get; private set; }
    
    public override async Task OnStopAsync()
    {
        if (jobExecutionEngine is null)
        {
            return;
        }
        
        await jobExecutionEngine.FlushToMasterAsync();
    }
    
    public void DefineBucketId(string bucketId, JobPriority priority)
    {
        this.BucketId = bucketId;
        this.Priority = priority;
        
        logger.Debug($"Bucket defined. bucketId {bucketId}, priority {priority}", JobMasterLogCategory.Bucket, bucketId);
    }
}
