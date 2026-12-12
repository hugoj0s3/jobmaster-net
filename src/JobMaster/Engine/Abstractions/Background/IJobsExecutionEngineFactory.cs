using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Cancellation;

namespace JobMaster.Engine.Abstractions.Background;

internal interface IJobsExecutionEngineFactory
{
    IJobsExecutionEngine GetOrCreate(IEngineAgentWorker backgroundAgentWorker, StopControl runnerStopControl, JobPriority priority, string bucketId);
    IJobsExecutionEngine? Get(string bucketId);
}
