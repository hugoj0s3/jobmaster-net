using JobMaster.Sdk;
using JobMaster.Configuration;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Ioc.Definitions;

namespace JobMaster.Engine.Ioc.Setup.Selectors;

internal sealed class AgentWorkerSelector : IAgentWorkerSelector
{
    private readonly ClusterConfigBuilder root;
    private readonly WorkerDefinition worker;
    public AgentWorkerSelector(ClusterConfigBuilder root, WorkerDefinition worker)
    {
        this.root = root;
        this.worker = worker;
    }

    public IAgentWorkerSelector AgentConnName(string agentConnName)
    {
        worker.AgentConnectionName = agentConnName;
        return this;
    }

    public IAgentWorkerSelector WorkerName(string workerName)
    {
        worker.WorkerName = workerName;
        return this;
    }

    public IAgentWorkerSelector WorkerLane(string workerLane)
    {
        worker.WorkerLane = workerLane;
        return this;
    }

    public IAgentWorkerSelector TransferBatchSize(int batchSize)
    {
        worker.TransferBatchSize = batchSize;
        return this;
    }

    public IAgentWorkerSelector BucketBufferSize(int bufferSize)
    {
        worker.BucketBufferSize = bufferSize;
        return this;
    }

    public IAgentWorkerSelector BucketBufferLeadTime(TimeSpan leadTime)
    {
        if (leadTime > JobMasterConstants.OnBoardingWindow)
        {
            throw new ArgumentException($"BucketBufferLeadTime must be at most {JobMasterConstants.OnBoardingWindow} (got {leadTime}).", nameof(leadTime));
        }

        if (leadTime < TimeSpan.FromMilliseconds(250))
        {
            throw new ArgumentException($"BucketBufferLeadTime must be at least {TimeSpan.FromMilliseconds(250)} (got {leadTime}).", nameof(leadTime));
        }
        
        worker.BucketBufferLeadTime = leadTime;
        return this;
    }

    public IAgentWorkerSelector BucketQtyConfig(JobPriority priority, int qty)
    {
        worker.BucketQty[priority] = qty;
        return this;
    }
    
    public IAgentWorkerSelector SetWorkerMode(AgentWorkerMode mode)
    {
        worker.Mode = mode;
        return this;
    }

    public IAgentWorkerSelector SkipWarmUpTime()
    {
        worker.SkipWarmUpTime = true;
        return this;
    }
    
    public IAgentWorkerSelector ParallelismFactor(double factor)
    {
        worker.ParallelismFactor = factor;
        return this;
    }
}