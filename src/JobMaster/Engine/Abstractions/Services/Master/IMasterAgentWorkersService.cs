using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Models.Agents;

namespace JobMaster.Engine.Abstractions.Services.Master;

internal interface IMasterAgentWorkersService : IJobMasterClusterAwareService
{
    IList<AgentWorkerModel> QueryWorkers(string? agentConnectionId = null, bool useCache = true);
    Task<IList<AgentWorkerModel>> QueryWorkersAsync(string? agentConnectionId = null, bool useCache = true);
    
    AgentWorkerModel? GetWorker(string workerId);
    Task<AgentWorkerModel?> GetWorkerAsync(string workerId);
    Task<AgentWorkerSnapshot> RegisterWorkerAsync(
        string? agentConnectionId, 
        string? workerName, 
        string? workerLane, 
        AgentWorkerMode mode, 
        double parallelismFactor);
    
    void DeleteWorker(string workerId);
    Task DeleteWorkerAsync(string workerId);
}