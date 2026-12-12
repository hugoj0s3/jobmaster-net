using System.Diagnostics;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Background;
using JobMaster.Sdk.Cancellation;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Runners;

namespace JobMaster.Engine.Abstractions.Background;

/// <summary>
/// Runs one <see cref="IJobMasterRunner"/> on a worker: its task, its stop control and its loop (ticks, intervals,
/// worker slots, failure back-off). The runner itself only holds the logic of a tick.
/// </summary>
internal sealed class RunnerLifeCycle
{
    private const int MaxOfConsecutiveFails = 15;
    private const int StopTimeoutSeconds = 10;
    private const int MaxOfConsecutiveToDelay = 3;

    private readonly IEngineAgentWorker worker;
    private readonly IJobMasterLogger logger;
    private readonly IKnownExceptionIdentifier knownExceptionIdentifier;
    private readonly bool isBucketRunner;
    private Task? taskRunner;

    // Inside the runner's own task, so StopAsync can tell a stop that comes from the runner itself.
    private readonly AsyncFlowGuard ownTask = new();

    public RunnerLifeCycle(IEngineAgentWorker worker, IJobMasterRunner runner)
    {
        this.worker = worker;
        Runner = runner ?? throw new ArgumentNullException(nameof(runner));
        isBucketRunner = runner is IBucketRunner;
        logger = worker.GetClusterAwareService<IJobMasterLogger>();
        knownExceptionIdentifier = worker.GetClusterAwareComponent<IKnownExceptionIdentifier>();
    }

    public IJobMasterRunner Runner { get; }

    public double ConsecutiveFailedCount { get; private set; }

    public int ConsecutiveFailedCountToDelay { get; private set; }

    /// <summary>The runner's stop control: created when the life cycle starts, and only the life cycle stops it.</summary>
    public StopControl StopControl { get; private set; } = StopControl.None;

    public Task StartAsync()
    {
        var runtime = worker.Runtime ?? throw new InvalidOperationException($"Runner {Runner.GetType().Name} has no runtime to get its stop controls from.");
        StopControl = runtime.StopControlFactory.ForRunner(worker.StopControl);

        // Listed before the task starts: the task removes it when it ends, which can be right away.
        worker.RunnerLifeCycles.Add(this);

        // No token on Task.Run: a task cancelled before it starts would skip RunAsync and its cleanup.
        var token = StopControl.StopToken;
        taskRunner = Task.Run(() => RunAsync(token));
        return Task.CompletedTask;
    }

    /// <summary>
    /// Cancels the runner and waits (bounded) for its task, which runs <see cref="IJobMasterRunner.OnStopAsync"/> when it ends.
    /// </summary>
    public async Task StopAsync()
    {
        if (StopControl.IsNone)
        {
            return;
        }

        await StopControl.StopAsync();

        // Called from this runner's own task (its tick, or a worker stop it started): waiting would wait on itself.
        if (ownTask.IsInside || taskRunner is null)
        {
            return;
        }

        var timeout = Task.Delay(TimeSpan.FromSeconds(StopTimeoutSeconds));
        if (await Task.WhenAny(taskRunner, timeout) == timeout)
        {
            logger.Warn($"Runner {Runner.GetType().Name} did not stop within {StopTimeoutSeconds} seconds; its cleanup runs when it does.", JobMasterLogCategory.AgentWorker, worker.AgentWorkerId);
        }
    }

    private async Task RunAsync(CancellationToken ct)
    {
        ownTask.Enter();
        var loopStarted = false;
        try
        {
            await Runner.OnStartAsync(StopControl);
            loopStarted = true;
            await RunLoopAsync(ct);
        }
        finally
        {
            // Once per run, however the loop ended (stop, cancelled mid-delay, failure threshold).
            worker.RunnerLifeCycles.Remove(this);
            try
            {
                await Runner.OnStopAsync();
            }
            catch (Exception e)
            {
                logger.Error($"Runner {Runner.GetType().Name} OnStopAsync failed.", JobMasterLogCategory.AgentWorker, worker.AgentWorkerId, exception: e);
            }

            await HandOverBucketAsync();

            // An infrastructure runner ending stops its worker (returns at once if the worker is already stopping).
            if (!isBucketRunner && loopStarted)
            {
                await worker.StopImmediatelyAsync();
            }
        }
    }

    // A bucket runner that stops leaves its bucket to another worker, unless the bucket is being drained.
    private async Task HandOverBucketAsync()
    {
        if (Runner is not IBucketRunner { BucketId: { Length: > 0 } bucketId })
        {
            return;
        }

        try
        {
            await worker.WorkerClusterOperations.MarkBucketAsLostIfNotDrainingAsync(bucketId);
        }
        catch (Exception e)
        {
            logger.Error($"Runner {Runner.GetType().Name} failed to hand over bucket {bucketId}.", JobMasterLogCategory.Bucket, bucketId, exception: e);
        }
    }

    private async Task RunLoopAsync(CancellationToken ct)
    {
        while (true)
        {
            if (ConsecutiveFailedCount >= MaxOfConsecutiveFails && !Runner.IsKeepAlive)
            {
                break;
            }
            
            if (ct.IsCancellationRequested)
            {
                break;
            }
            
            if (worker.StopControl.IsStopping())
            {
                break;
            }
            
            if (ConsecutiveFailedCountToDelay >= MaxOfConsecutiveToDelay && !Runner.IsKeepAlive)
            {
                ConsecutiveFailedCountToDelay = 0;
                await RunnerDelayUtil.DelayAsync(TimeSpan.FromSeconds(30), ct);
                continue;
            }
            
            // Skip execution during worker initialization (except KeepAliveRunners)
            // This prevents deadlocks during bucket creation
            if (!worker.IsInitialized && !Runner.IsKeepAlive)
            {
                await RunnerDelayUtil.DelayAsync(TimeSpan.FromSeconds(5), ct);
                continue;
            }
            
            SemaphoreSlim? semaphoreSlimToRelease = null;
            
            if (Runner.UsesSemaphore)
            {
                semaphoreSlimToRelease = isBucketRunner
                    ? worker.BucketAwareSemaphoreSlim
                    : worker.MainSemaphoreSlim;

                var hasAcquiredSemaphore = await semaphoreSlimToRelease.WaitAsync(TimeSpan.FromSeconds(30), ct);

                if (!hasAcquiredSemaphore)
                {
                    await RunnerDelayUtil.DelayAsync(TimeSpan.FromSeconds(1), ct);
                    continue;
                }
            }

            var plannedDelay = TimeSpan.Zero;
            var plannedEarlyReleaseChance = 0.0;

            try
            {
                var sw = Stopwatch.StartNew();
                var result = await Runner.OnTickAsync(ct);
                Exception? failureException = null;
                if (result.Status == TickResultStatus.Failed)
                {
                    failureException = result.Exception ?? new Exception(result.ErrorMessage ?? "Unknown error");
                    ConsecutiveFailedCountToDelay++;
                    ConsecutiveFailedCount += CalcFailureWeight(failureException);
                }
                else if (result.Status == TickResultStatus.Success && ConsecutiveFailedCount > 0)
                {
                    ConsecutiveFailedCountToDelay = 0;
                    ConsecutiveFailedCount = 0;
                }

                // Only apply delay if the operation was successful or didn't run
                // Failed operations will be retried after their specified delay
                (plannedDelay, plannedEarlyReleaseChance) =  CalcDelay(result);
                sw.Stop();
                logger.Debug($"Runner {Runner.GetType().Name} tick completed. status={result.Status} elapsedMs={sw.ElapsedMilliseconds} plannedDelayMs={(long)plannedDelay.TotalMilliseconds}", JobMasterLogCategory.AgentWorker, worker.AgentWorkerId);

                if (failureException is not null)
                {
                    await Runner.OnTickFailureAsync(failureException, ct);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                // Measure failure tick duration for observability
                logger.Debug($"Runner {Runner.GetType().Name} tick failed quickly. elapsed unknown due to exception.", JobMasterLogCategory.AgentWorker, worker.AgentWorkerId);
                ConsecutiveFailedCount += CalcFailureWeight(ex);
                await Runner.OnTickFailureAsync(ex, ct);

                plannedDelay = Runner.FailedInterval;
                plannedEarlyReleaseChance = 0.0;

                logger.Error($"Runner {Runner.GetType().Name} failure score: {ConsecutiveFailedCount:F2} / {MaxOfConsecutiveFails} (deadlocks and version conflicts are weighted less).", JobMasterLogCategory.AgentWorker, worker.AgentWorkerId, exception: ex);
            }
            finally
            {
                TimeSpan timeSpanBeforeRelease = RunnerDelayUtil.MaxTimeToReleaseSemaphore;
                TimeSpan timeSpanAfterRelease = TimeSpan.Zero;
                if (plannedDelay < RunnerDelayUtil.MaxTimeToReleaseSemaphore)
                {
                    timeSpanBeforeRelease = plannedDelay;
                }
                else
                {
                    timeSpanAfterRelease = plannedDelay;
                }
                
                var firstDelayDuration = await RunnerDelayUtil.DelayAsync(timeSpanBeforeRelease, ct, earlyReleaseChance: plannedEarlyReleaseChance);
                semaphoreSlimToRelease?.Release();

                if (timeSpanAfterRelease > firstDelayDuration)
                {
                    await RunnerDelayUtil.DelayAsync(timeSpanAfterRelease - firstDelayDuration, ct);
                }
                
                await RunnerDelayUtil.DelayAsync(RunnerDelayUtil.CalcJitter((int)ConsecutiveFailedCount), ct);
            }
        }
    }
    
    private double CalcFailureWeight(Exception ex)
    {
        var knownId = knownExceptionIdentifier.Identify(ex);
        return knownId switch
        {
            StorageErrorKind.Deadlock => 0.25,
            StorageErrorKind.VersionConflict => 0.5,
            _ => 1.0
        };
    }
    
    private (TimeSpan, double) CalcDelay(OnTickResult onTickResult)
    {
        TimeSpan plannedDelay = TimeSpan.FromSeconds(1);
        double plannedEarlyReleaseChance = 0.1;
        switch (onTickResult.Status)
        {
            case TickResultStatus.Success when (worker.IsOnWarmUpTime()):
                plannedDelay = Runner.WarmUpInterval < onTickResult.Delay ? Runner.WarmUpInterval : onTickResult.Delay;
                plannedEarlyReleaseChance = 0.75;
                break;
            case TickResultStatus.Success:
                plannedDelay = onTickResult.Delay;
                break;
            case TickResultStatus.Skipped:
                plannedDelay = onTickResult.Delay;
                plannedEarlyReleaseChance = 0.9;
                break;
            case TickResultStatus.Locked when worker.IsOnWarmUpTime():
                plannedDelay = Runner.WarmUpInterval < onTickResult.Delay ? Runner.WarmUpInterval : onTickResult.Delay;
                plannedEarlyReleaseChance = 0.75;
                break;
            case TickResultStatus.Locked:
                plannedDelay = onTickResult.Delay;
                plannedEarlyReleaseChance = 0.9;
                break;
            case TickResultStatus.Failed:
                plannedDelay = onTickResult.Delay;
                break;
        }
        
        return (plannedDelay, plannedEarlyReleaseChance);
    }

}
