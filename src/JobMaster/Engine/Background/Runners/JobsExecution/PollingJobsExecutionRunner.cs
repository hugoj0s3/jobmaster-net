using JobMaster.Sdk.Runners;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Services;
using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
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

internal class PollingJobsExecutionRunner : BucketRunner, IJobsExecutionRunner
{
    private DateTime lastOnBoardingRunAtUtc = DateTime.MinValue;
    private IJobsExecutionEngine? jobExecutionEngine;
    
    private readonly IWorkerClusterOperations clusterOperations;
    private readonly IMasterBucketsService masterBucketsService;
    private readonly IAgentJobsDispatcherService agentJobsDispatcherService;
    private IJobsOnboardingSource? jobsOnboardingSource;

    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromMilliseconds(250);
    
    public PollingJobsExecutionRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        this.clusterOperations = backgroundAgentWorker.WorkerClusterOperations;
        this.masterBucketsService = backgroundAgentWorker.GetClusterAwareService<IMasterBucketsService>();
        this.agentJobsDispatcherService = backgroundAgentWorker.GetClusterAwareService<IAgentJobsDispatcherService>();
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

        if (bucket.Status != BucketRecordStatus.Active && bucket.Status != BucketRecordStatus.Completing)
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
            await jobsOnboardingSource!.PullAsync(
                countAvailability, 
                DateTime.UtcNow.Add(BackgroundAgentWorker.BucketBufferLeadTime));
        
        // Perform queue maintenance (abort timeouts, start queued) and decide if we should skip
        foreach (var job in jobs)
        {
            var result = await jobExecutionEngine.TryOnBoardingJobAsync(job, forceIfNoCapacity: true);
            Logger.Debug($"JobId={job.Id.ToBase64()} OnBoardingResult={result}", JobMasterLogCategory.Job, job.Id);
            if (result == OnBoardingResult.Accepted)
            {
                continue;
            }

            if (result == OnBoardingResult.TooEarly)
            {
                job.MarkAsHeldOnMaster();
                await clusterOperations.ExecWithRetryAsync(async (o) => await o.UpdateAsync(job));
                Logger.Warn($"Job is too early to onboard. JobId={job.Id.ToBase64()} NextPlanExecutionAt={job.NextPlanExecutionAt:O} Now={DateTime.UtcNow:O}", JobMasterLogCategory.Job, job.Id);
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
            
            Logger.Error($"Unexpected OnBoardingResult. JobId={job.Id.ToBase64()} Result={result}", JobMasterLogCategory.Job, job.Id);
            job.MarkAsHeldOnMaster();
            await clusterOperations.ExecWithRetryAsync(async (o) => await o.UpdateAsync(job));
        }
    }

    public JobRecordPriority Priority { get; private set; }
    
    public override async Task OnStopAsync()
    {
        if (jobExecutionEngine is null)
        {
            return;
        }
        
        await jobExecutionEngine.FlushToMasterAsync();
    }
    
    public override void DefineBucket(BucketRecord bucket)
    {
        base.DefineBucket(bucket);
        this.Priority = bucket.Priority;
        this.jobsOnboardingSource = new StandardBucketJobsOnboardingSource(agentJobsDispatcherService, bucket.GetAgentConnectionId(), bucket.Id);

        Logger.Debug($"Bucket defined. bucketId {bucket.Id}, priority {Priority}", JobMasterLogCategory.Bucket, bucket.Id);
    }
}
