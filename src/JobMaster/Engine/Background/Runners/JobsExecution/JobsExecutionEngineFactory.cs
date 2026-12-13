using JobMaster.Sdk.Runners;
using System.Collections.Concurrent;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Cancellation;

namespace JobMaster.Engine.Background.Runners.JobsExecution;

internal class JobsExecutionEngineFactory : IJobsExecutionEngineFactory
{
    private readonly ConcurrentDictionary<string, IJobsExecutionEngine> engines = new();
    
    public IJobsExecutionEngine GetOrCreate(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker,
        StopControl runnerStopControl,
        JobPriority priority, 
        string bucketId)
    {
        var key = GetKey(priority, bucketId);
        
        return engines.GetOrAdd(key, _ => new JobsExecutionEngine(backgroundAgentWorker, runnerStopControl, bucketId, priority));
    }
    
    public IJobsExecutionEngine? Get(string bucketId)
    {
        return engines.TryGetValue(bucketId, out var engine) ? engine : null;
    }
    
    private static string GetKey(JobPriority priority, string bucketId)
    {
        return $"{bucketId}";
    }
}
