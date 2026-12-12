using JobMaster.Sdk.Models;
using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Sdk.Cancellation;

namespace JobMaster.Engine.Abstractions.Background;

/// <summary>The worker as the engine sees it: the SDK view plus its runtime, lifecycle, slots and job engines.</summary>
internal interface IEngineAgentWorker : IJobMasterBackgroundAgentWorker
{
    JobMasterClusterConnectionConfig ClusterConnConfig { get; }
    IJobMasterRuntime? Runtime { get; }
    IServiceProvider MainServiceProvider { get; }

    Task StartAsync();
    Task StopImmediatelyAsync();

    /// <summary>
    /// Graceful stop: takes no new jobs and runs the ones it has for <paramref name="period"/> (at least
    /// <see cref="JobMasterConstants.MinGracefulStopPeriod"/>; default
    /// <see cref="JobMasterConstants.DefaultGracefulStopPeriod"/>), then stops immediately.
    /// </summary>
    void RequestGracefulStop(TimeSpan? period = null);

    SemaphoreSlim BucketAwareSemaphoreSlim { get; }
    SemaphoreSlim MainSemaphoreSlim { get; }

    /// <summary>The life cycles of the runners running on this worker.</summary>
    RunnerRegistry RunnerLifeCycles { get; }

    void RegisterRuntimeBucket(BucketRecord bucket);
}
