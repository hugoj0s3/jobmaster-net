using JobMaster.Sdk.Utils;
using JobMaster.Engine.Models;
using System.Diagnostics;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Repositories;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;
using JobMaster.Sdk;

namespace JobMaster.NatsJetStream.Background;

internal class NatsJetStreamJobsExecutionRunner : NatsJetStreamRunnerBase<JobRecord>, IJobsExecutionRunner
{
    private IJobsExecutionEngine? jobsExecutionEngine;
    private readonly Stopwatch lifetimeSw = new();
    private volatile TaskCompletionSource<bool> pulseSignal = new();
    
    public NatsJetStreamJobsExecutionRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
        lifetimeSw.Start();
    }

    protected override string GetFullBucketAddressId(string bucketId) => FullBucketAddressIdsUtil.GetJobProcessingBucketAddress(bucketId);

    protected override bool LostRisk() => false;

    protected override string GetRunnerDescription() => "JobExecution";

    protected override IReadOnlyCollection<BucketRecordStatus> ValidBucketStatuses() => new[] { BucketRecordStatus.Active, BucketRecordStatus.Completing };

    protected override JobRecord Deserialize(string json)
    {
        return AgentMessagePayloadMapper.DeserializeJob(json);
    }

    protected override async Task ProcessPayloadAsync(JobRecord payload, MsgAckGuard ackGuard)
    {
        // Wait for the next pulse cycle to fully complete before processing — ensures flush has run and
        // slots may have been freed. Triggered when the engine is full, or randomly (5%) as light backpressure.
        if (jobsExecutionEngine?.HasOnBoardingAvailability() == false || JobMasterRandomUtil.GetBoolean(0.05))
            await Task.WhenAny(pulseSignal.Task, Task.Delay(TimeSpan.FromMilliseconds(1500)));

        await DoProcessPayloadAsync(payload, ackGuard);
    }

    private async Task DoProcessPayloadAsync(JobRecord payload, MsgAckGuard ackGuard)
    {
        Logger.Debug($"Processing payload: JobId={payload.Id.ToBase64()}");
        
        var utcNow = DateTime.UtcNow;
        if (jobsExecutionEngine is null)
        {
            jobsExecutionEngine = this.BackgroundAgentWorker.GetOrCreateEngine(this.StopControl, this.Priority, this.BucketId!);
        }
        
        var onBoardingResult = await jobsExecutionEngine.TryOnBoardingJobAsync(payload);

        if (onBoardingResult == OnBoardingResult.Cancelled)
        {
            // Job was cancelled (e.g., recurring schedule cancelled) - ACK to remove from queue
            Logger.Debug($"{GetRunnerDescription()}: Job cancelled. JobId={payload.Id.ToBase64()} Status={payload.Status}", JobMasterLogCategory.Job, payload.Id);
            return; // Message will be ACK'd automatically by NatsJetStreamRunnerBase
        }

        if (onBoardingResult == OnBoardingResult.TooEarly)
        {
            // Scheduling guard: avoid onboarding too early
            if (payload.GetSafeNextPlanExecutionAt() > utcNow + NatsJetStreamConstants.MaxThreshold.Add(JobMasterClock.ClockSkewPadding))
            {
                payload.MarkAsHeldOnMaster();
                await this.BackgroundAgentWorker.WorkerClusterOperations.ExecWithRetryAsync(o => o.Upsert(payload));
                Logger.Warn($"{GetRunnerDescription()}: NextPlanExecutionAt > 2 minutes. HeldOnMaster and terminated. JobId={payload.Id.ToBase64()} NextPlanExecutionAt={payload.NextPlanExecutionAt:O} now={utcNow:O}", JobMasterLogCategory.Job, payload.Id);
                return;
            }

            var target = payload.GetSafeNextPlanExecutionAt() - BackgroundAgentWorker.BucketBufferLeadTime;
            var delay = target > utcNow ? target - utcNow : TimeSpan.Zero;
            // Only add jitter when there is a real delay, to spread out redeliveries.
            // For immediate jobs (delay == Zero) jitter would just waste time.
            var jitter = delay > TimeSpan.Zero
                ? TimeSpan.FromMilliseconds(JobMasterRandomUtil.GetInt(5, 50))
                : TimeSpan.Zero;

            await ackGuard.TryNakAsync(delay + jitter);

            Logger.Debug($"{GetRunnerDescription()}: NextPlanExecutionAt > {JobMasterConstants.OnBoardingWindow.TotalSeconds:F0}s ahead. Nak with delay={delay}. JobId={payload.Id.ToBase64()} NextPlanExecutionAt={payload.NextPlanExecutionAt:O} now={utcNow:O}", JobMasterLogCategory.Job, payload.Id);
            return;
        }

        if (onBoardingResult == OnBoardingResult.MovedToMaster)
        {
            Logger.Debug($"{GetRunnerDescription()}: MovedToMaster. JobId={payload.Id.ToBase64()}", JobMasterLogCategory.Job, payload.Id);
            return;
        }

        if (onBoardingResult == OnBoardingResult.Invalid)
        {
            Logger.Warn($"{GetRunnerDescription()}: Invalid onboarding result. JobId={payload.Id.ToBase64()} Status={payload.Status}", JobMasterLogCategory.Job, payload.Id);
            payload.MarkAsHeldOnMaster();
            await this.BackgroundAgentWorker.WorkerClusterOperations.ExecWithRetryAsync(o => o.Upsert(payload));
            return;
        }

        if (onBoardingResult == OnBoardingResult.Busy)
        {
            var busyResult = await ackGuard.TryNakBusyAsync();

            if (busyResult == NackBusyResult.RetriesExhausted)
            {
                payload.MarkAsHeldOnMaster();
                await this.BackgroundAgentWorker.WorkerClusterOperations.ExecWithRetryAsync(o => o.Upsert(payload));
                Logger.Warn($"{GetRunnerDescription()}: Onboarding busy, retries exhausted. Moved to master. JobId={payload.Id.ToBase64()}", JobMasterLogCategory.Job, payload.Id);
            }
            else
            {
                Logger.Debug($"{GetRunnerDescription()}: Onboarding busy, NAK'd for retry. JobId={payload.Id.ToBase64()}", JobMasterLogCategory.Job, payload.Id);
            }

            return;
        }
    }

    protected override async Task DoOnTickAsync(CancellationToken ct)
    {
        if (jobsExecutionEngine is null) return;
        
        await jobsExecutionEngine.PulseAsync();
        
        var prev = Interlocked.Exchange(ref pulseSignal, new TaskCompletionSource<bool>());
        prev.TrySetResult(true);
    }

    protected override Task<bool> ShouldAckAfterLockAsync(JobRecord payload, CancellationToken ct) => Task.FromResult(true);

    public override void DefineBucket(BucketRecord bucket)
    {
        base.DefineBucket(bucket);
        this.Priority = bucket.Priority;

        Logger.Debug($"Bucket defined. bucketId {bucket.Id}, priority {Priority}", JobMasterLogCategory.Bucket, bucket.Id);
    }
    
    public override async Task OnStopAsync()
    {
        // 1. Standard Backbone Shutdown (stops subscribers and waits for loops)
        await base.OnStopAsync();

        this.Logger.Info($"{GetRunnerDescription()}: Starting flush of buffered jobs for {BucketId}.", JobMasterLogCategory.Bucket, BucketId);

        if (jobsExecutionEngine is not null)
        {
            await jobsExecutionEngine.FlushToMasterAsync().ConfigureAwait(false);
        }
    }

    public JobRecordPriority Priority { get; internal set; }

    public override TimeSpan WarmUpInterval => TimeSpan.FromMilliseconds(125);
    
    protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromMilliseconds(250);

}