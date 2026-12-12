using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

public interface IMasterAgentWorkersService : IJobMasterClusterAwareService
{
    IList<AgentWorkerRecord> QueryWorkers(string? agentConnectionId = null, bool useCache = true);
    Task<IList<AgentWorkerRecord>> QueryWorkersAsync(string? agentConnectionId = null, bool useCache = true);

    AgentWorkerRecord? GetWorker(string workerId);
    Task<AgentWorkerRecord?> GetWorkerAsync(string workerId);

    /// <summary>Registers a new worker, registering the current process as a host first, and returns it.</summary>
    Task<AgentWorkerRecord> RegisterWorkerAsync(
        string? agentConnectionId,
        string? workerName,
        string? workerLane,
        AgentWorkerRecordMode mode,
        double parallelismFactor);

    void DeleteWorker(string workerId);
    Task DeleteWorkerAsync(string workerId);
}
