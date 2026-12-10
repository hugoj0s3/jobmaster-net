using JobMaster.Engine.Background.Cancellation;

namespace JobMaster.Engine.Abstractions.Background;

internal interface IJobsExecutionEngineFactory
{
    IJobsExecutionEngine GetOrCreate(IJobMasterBackgroundAgentWorker backgroundAgentWorker, StopControl runnerStopControl, JobMasterPriority priority, string bucketId);
    IJobsExecutionEngine? Get(string bucketId);
}
