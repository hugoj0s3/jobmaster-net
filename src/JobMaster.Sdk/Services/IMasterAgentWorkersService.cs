using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

public interface IMasterAgentWorkersService : IJobMasterClusterAwareService
{
    IList<AgentWorkerRecord> QueryWorkers(string? agentConnectionId = null, bool useCache = true);
    Task<IList<AgentWorkerRecord>> QueryWorkersAsync(string? agentConnectionId = null, bool useCache = true);

    AgentWorkerRecord? GetWorker(string workerId);
    Task<AgentWorkerRecord?> GetWorkerAsync(string workerId);

    /// <summary>Reads the worker from the database, for a caller that needs it right after it was registered.</summary>
    Task<AgentWorkerRecord?> GetWorkerFreshAsync(string workerId);

    /// <summary>Registers a new worker, registering the current process as a host first, and returns it.</summary>
    Task<AgentWorkerRecord> RegisterWorkerAsync(
        string? agentConnectionId,
        string? workerName,
        string? workerLane,
        AgentWorkerRecordMode mode,
        double parallelismFactor);

    void DeleteWorker(string workerId);
    Task DeleteWorkerAsync(string workerId);

    /// <summary>
    /// Saves <see cref="AgentWorkerRecord.StoppingSince"/> and <see cref="AgentWorkerRecord.StopGracePeriod"/> on the worker,
    /// called by the worker when it begins to stop. When it's already stopping, the earliest end is kept: only a
    /// shorter stop (immediate during graceful) changes the period. Nothing happens for a missing worker.
    /// </summary>
    /// <param name="workerId">The worker's ID.</param>
    /// <param name="period">The grace from now: a graceful stop's period, zero for an immediate stop.</param>
    Task MarkStoppingAsync(string workerId, TimeSpan period);

    /// <inheritdoc cref="MarkStoppingAsync"/>
    void MarkStopping(string workerId, TimeSpan period);

    /// <summary>
    /// Asks the worker to stop gracefully: it takes no new jobs, runs the ones it has for <paramref name="period"/>,
    /// then stops immediately. Only the worker stops, not the process; it comes back when the app restarts.
    /// </summary>
    /// <param name="workerId">The worker's ID.</param>
    /// <param name="period">
    /// How long its jobs may run; <see langword="null"/> for <see cref="JobMasterConstants.DefaultGracefulStopPeriod"/>.
    /// </param>
    /// <exception cref="ArgumentException">
    /// <paramref name="period"/> is under <see cref="JobMasterConstants.MinGracefulStopPeriod"/>.
    /// </exception>
    Task<WorkerStopResult> TryStopGracefullyAsync(string workerId, TimeSpan? period = null);

    /// <summary>
    /// Asks the worker to stop now: its running jobs get <see cref="JobMasterConstants.ImmediateGracefulStopPeriod"/>,
    /// the others go back to master, and its buckets are handed over. Wins over a graceful stop under way. Only the
    /// worker stops, not the process; it comes back when the app restarts.
    /// </summary>
    /// <param name="workerId">The worker's ID.</param>
    Task<WorkerStopResult> TryStopImmediatelyAsync(string workerId);
}
