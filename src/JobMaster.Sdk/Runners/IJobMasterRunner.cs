using JobMaster.Sdk.Cancellation;
using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Runners;

/// <summary>
/// A background runner: the logic of one tick, repeated by the engine. The engine owns the loop (start, stop,
/// intervals, failure back-off); start and stop a runner through <see cref="IJobMasterBackgroundAgentWorker"/>. Each runner role has
/// its own interface, and any role can be replaced. <see cref="JobMasterRunner"/> is the usual base class.
/// </summary>
public interface IJobMasterRunner
{
    /// <summary>
    /// Runs once, before the first tick. <paramref name="stopControl"/> is the runner's level of the stop tree, owned by
    /// the engine: stopped when the worker stops or the runner is stopped, aborted when the worker aborts. The runner
    /// keeps it to read; only the engine stops it.
    /// </summary>
    Task OnStartAsync(StopControl stopControl);

    /// <summary>One unit of work. The result tells the engine how long to wait before the next tick.</summary>
    Task<OnTickResult> OnTickAsync(CancellationToken ct);

    /// <summary>Runs after a failed tick, whether it threw or returned a failed result.</summary>
    Task OnTickFailureAsync(Exception ex, CancellationToken ct);

    /// <summary>Runs once when the runner stops, however its loop ended.</summary>
    Task OnStopAsync();

    /// <summary>How long the runner waits after a successful tick.</summary>
    TimeSpan SucceedInterval { get; }

    /// <summary>Replaces <see cref="SucceedInterval"/>. Called before the runner starts.</summary>
    void OverrideSucceedInterval(TimeSpan interval);

    /// <summary>The longest wait after a tick while the worker is warming up.</summary>
    TimeSpan WarmUpInterval { get; }

    /// <summary>How long the runner waits after a tick that threw.</summary>
    TimeSpan FailedInterval { get; }

    /// <summary>
    /// Whether the runner keeps ticking whatever happens: before the worker is initialized and after repeated
    /// failures. Only for heartbeats.
    /// </summary>
    bool IsKeepAlive { get; }

    /// <summary>Whether each tick waits for one of the worker's limited slots, shared with the other runners.</summary>
    bool UsesSemaphore { get; }

    /// <summary>The stop control given to <see cref="OnStartAsync"/>, or <see cref="StopControl.None"/> before it.</summary>
    StopControl StopControl { get; }
}

/// <summary>
/// A runner that works on one bucket. It is registered per repo type, and a new one is created for each bucket.
/// When it stops, the engine hands its bucket over unless the bucket is draining.
/// </summary>
public interface IBucketRunner : IJobMasterRunner
{
    string? BucketId { get; }

    /// <summary>Sets the bucket the runner works on. Called once, before the runner starts.</summary>
    void DefineBucket(BucketRecord bucket);
}

/// <summary>A bucket runner resolved by the repo type of the agent connection's transport side.</summary>
public interface ITransportBucketRunner : IBucketRunner
{
}

/// <summary>A bucket runner resolved by the repo type of the agent connection's execution side.</summary>
public interface IExecutionBucketRunner : IBucketRunner
{
}
