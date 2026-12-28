using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk.Cancellation;

namespace JobMaster.Engine.Background.Runners;

/// <summary>
/// Coordinates a worker's two stops (terms in <see cref="JobMasterStopControlFactory"/>) from its stop signals, read
/// from memory: a <see cref="SignalType.WorkerImmediateStop"/> calls <c>StopImmediatelyAsync</c>, also during a
/// graceful stop; a <see cref="SignalType.WorkerGracefulStop"/> calls <c>RequestGracefulStop</c> with the signal's
/// period. Once a graceful stop's period has elapsed, forces an immediate stop. The worker acks the signals at the end
/// of <c>StopImmediatelyAsync</c>, after its buckets are handed over. Started on every worker, whatever the modes.
/// </summary>
internal class WorkerStopCoordinatorRunner : JobMasterRunner, IWorkerStopCoordinatorRunner
{
    private readonly IMasterSignalService signalService;
    private readonly IJobMasterLogger logger;

    // The stop signals in memory change no faster than this.
    protected override TimeSpan DefaultSucceedInterval => JobMasterConstants.WorkerImmediateStopSignalsAllowDiscrepancy;

    public WorkerStopCoordinatorRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker)
        : base(backgroundAgentWorker)
    {
        signalService = backgroundAgentWorker.GetClusterAwareService<IMasterSignalService>();
        logger = backgroundAgentWorker.GetClusterAwareService<IJobMasterLogger>();
    }

    public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
    {
        if (BackgroundAgentWorker.StopImmediatelyRequested)
        {
            return OnTickResult.Failed(this);
        }

        var workerId = BackgroundAgentWorker.AgentWorkerId;
        var immediateStops = await signalService.GetAsync(SignalType.WorkerImmediateStop, workerId);
        if (immediateStops.Count > 0)
        {
            logger.Info("Immediate stop requested by a signal.", JobMasterLogCategory.AgentWorker, workerId);
            await BackgroundAgentWorker.StopImmediatelyAsync();
            return OnTickResult.Success(TimeSpan.Zero);
        }

        if (!BackgroundAgentWorker.GracefulStopRequested)
        {
            var gracefulStops = 
                await signalService.GetAsync(SignalType.WorkerGracefulStop, workerId);
            
            if (gracefulStops.Count > 0)
            {
                var period = GracefulStopPeriod(gracefulStops[0]);
                logger.Info($"Graceful stop requested by a signal, for {period ?? JobMasterConstants.DefaultGracefulStopPeriod}.",
                    JobMasterLogCategory.AgentWorker, workerId);
                BackgroundAgentWorker.RequestGracefulStop(period);
                return OnTickResult.Success(TimeSpan.Zero);
            }

            return OnTickResult.Success(this);
        }

        // Graceful stop under way. Until the stop is saved on the worker's record, it can still get lost buckets that
        // nobody drains (DrainRunnersCoordinator skips while stopping): keep trying every tick.
        if (!BackgroundAgentWorker.MarkedAsStopping)
        {
            await BackgroundAgentWorker.MarkAsStoppingAsync();
        }

        // Once its period has elapsed, stop immediately.
        var stopDeadline = BackgroundAgentWorker.GracefulStopRequestedAt!.Value.Add(BackgroundAgentWorker.GracefulStopPeriod!.Value);
        if (DateTime.UtcNow < stopDeadline)
        {
            return OnTickResult.Success(this);
        }

        await BackgroundAgentWorker.StopImmediatelyAsync();
        return OnTickResult.Success(TimeSpan.FromSeconds(10));
    }

    // The signal's period, or null (the default period) when it carries none that can be used.
    private TimeSpan? GracefulStopPeriod(SignalRecord signal)
    {
        var period = WorkerStopSignals.TryReadGracefulStopPeriod(signal);
        if (period >= JobMasterConstants.MinGracefulStopPeriod)
        {
            return period;
        }

        logger.Warn($"The graceful stop signal carries no valid period (at least {JobMasterConstants.MinGracefulStopPeriod}): " +
                    $"the default {JobMasterConstants.DefaultGracefulStopPeriod} is used.",
            JobMasterLogCategory.AgentWorker, BackgroundAgentWorker.AgentWorkerId);
        return null;
    }
}
