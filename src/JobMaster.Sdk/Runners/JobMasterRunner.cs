using JobMaster.Sdk.Cancellation;
using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Runners;

/// <summary>
/// Base class for runners: the worker, its log writer, no-op hooks and the interval defaults.
/// Implement <see cref="OnTickAsync"/>.
/// </summary>
public abstract class JobMasterRunner : IJobMasterRunner
{
    private TimeSpan? succeedIntervalOverride;

    protected JobMasterRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
    {
        BackgroundAgentWorker = backgroundAgentWorker ?? throw new ArgumentNullException(nameof(backgroundAgentWorker));
    }

    /// <summary>The worker the runner runs on.</summary>
    protected IJobMasterBackgroundAgentWorker BackgroundAgentWorker { get; }

    /// <summary>The cluster's log writer (the worker's).</summary>
    protected IJobMasterLogWriter Logger => BackgroundAgentWorker.Logger;

    public StopControl StopControl { get; private set; } = StopControl.None;

    Task IJobMasterRunner.OnStartAsync(StopControl stopControl)
    {
        StopControl = stopControl;
        return OnStartAsync(stopControl.StopToken);
    }

    /// <summary>Runs once, before the first tick; <see cref="StopControl"/> is already set.</summary>
    protected virtual Task OnStartAsync(CancellationToken ct) => Task.CompletedTask;

    public abstract Task<OnTickResult> OnTickAsync(CancellationToken ct);

    public virtual Task OnTickFailureAsync(Exception ex, CancellationToken ct) => Task.CompletedTask;

    public virtual Task OnStopAsync() => Task.CompletedTask;

    /// <summary>The override, if one was set, otherwise <see cref="DefaultSucceedInterval"/>.</summary>
    public TimeSpan SucceedInterval => succeedIntervalOverride ?? DefaultSucceedInterval;

    /// <summary>The runner's own interval after a successful tick.</summary>
    protected abstract TimeSpan DefaultSucceedInterval { get; }

    public void OverrideSucceedInterval(TimeSpan interval) => succeedIntervalOverride = interval;

    public virtual TimeSpan WarmUpInterval => SucceedInterval;

    public virtual TimeSpan FailedInterval => OnTickResult.Failed(this).Delay;

    public virtual bool IsKeepAlive => false;

    public virtual bool UsesSemaphore => true;
}

/// <summary>Base class for bucket runners: keeps the bucket given by <see cref="DefineBucket"/>.</summary>
public abstract class BucketRunner : JobMasterRunner, IBucketRunner
{
    protected BucketRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker) : base(backgroundAgentWorker)
    {
    }

    public string? BucketId { get; private set; }

    /// <summary>Bucket runners don't wait for a slot: each bucket has its own runners.</summary>
    public override bool UsesSemaphore => false;

    public virtual void DefineBucket(BucketRecord bucket)
    {
        if (bucket is null || string.IsNullOrEmpty(bucket.Id))
            throw new ArgumentNullException(nameof(bucket));

        if (!string.IsNullOrEmpty(BucketId))
            throw new InvalidOperationException("BucketId is already defined.");

        BucketId = bucket.Id;
    }
}
