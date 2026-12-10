using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Background.Runners;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Background.Runners.DrainRunners;
using JobMaster.Engine.Background.Runners.JobsExecution;
using JobMaster.Engine.Background.Runners.SavePendingJobs;
using JobMaster.Engine.Background.Runners.SavePendingRecurringSchedule;
using JobMaster.Engine.Ioc.Markups;

namespace JobMaster.Engine.Background.Runners;

internal class BucketRunnersFactory : JobMasterClusterAwareComponent, IBucketRunnersFactory
{
    private readonly IAgentComponentFactory agentComponentFactory;
    private IJobMasterClusterAwareComponentFactory AwareComponentFactory => JobMasterClusterAwareComponentFactories.GetFactory(this.ClusterConnConfig.ClusterId);
    
    public BucketRunnersFactory(
        IAgentComponentFactory agentComponentFactory, 
        JobMasterClusterConnectionConfig clusterConnectionConfig) : base(clusterConnectionConfig)
    {
        this.agentComponentFactory = agentComponentFactory;
    }
    
    
    
    public IDrainJobsRunner NewDrainJobsRunner(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker, 
        AgentConnectionId agentConnectionId)
    {
        return NewDrainSavePendingJobsRunner(backgroundAgentWorker, agentConnectionId);
    }

    public IDrainSavePendingJobsRunner NewDrainSavePendingJobsRunner(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker,
        AgentConnectionId agentConnectionId)
    {
        var agentJobsDispatcherRepository = agentComponentFactory.GetRepository(agentConnectionId);

        if (agentJobsDispatcherRepository.IsPollingBasedForSaving)
        {
            return new PollingDrainSavePendingJobsRunner(backgroundAgentWorker);
        }

        var agentCnnConfig = JobMasterClusterConnectionConfig.TryGet(this.ClusterConnConfig.ClusterId)
            ?.TryGetAgentConnectionConfig(agentConnectionId.IdValue);
        if (agentCnnConfig is null)
        {
            throw new InvalidOperationException($"Agent connection {agentConnectionId} not found");
        }

        return this.AwareComponentFactory.GetBucketAwareRunner<IDrainSavePendingJobsRunner>(agentCnnConfig.TransportConfig.RepositoryTypeId, backgroundAgentWorker);
    }

    public IDrainProcessingJobsRunner NewDrainProcessingJobsRunner(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker,
        AgentConnectionId agentConnectionId)
    {
        var agentJobsDispatcherRepository = agentComponentFactory.GetRepository(agentConnectionId);

        if (agentJobsDispatcherRepository.IsPollingBasedForProcessing)
        {
            return new PollingDrainProcessingJobsRunner(backgroundAgentWorker);
        }

        var agentCnnConfig = JobMasterClusterConnectionConfig.TryGet(this.ClusterConnConfig.ClusterId)
            ?.TryGetAgentConnectionConfig(agentConnectionId.IdValue);
        if (agentCnnConfig is null)
        {
            throw new InvalidOperationException($"Agent connection {agentConnectionId} not found");
        }

        return this.AwareComponentFactory.GetBucketAwareRunner<IDrainProcessingJobsRunner>(agentCnnConfig.ExecutionConfig.RepositoryTypeId, backgroundAgentWorker);
    }

    public IDrainSavePendingRecurringScheduleRunner NewDrainSavePendingRecurringScheduleRunner(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker,
        AgentConnectionId agentConnectionId)
    {
        var agentJobsDispatcherRepository = agentComponentFactory.GetRepository(agentConnectionId);

        if (agentJobsDispatcherRepository.IsPollingBasedForSaving)
        {
            return new PollingDrainSavePendingRecurringScheduleRunner(backgroundAgentWorker);
        }

        var agentCnnConfig = JobMasterClusterConnectionConfig.TryGet(this.ClusterConnConfig.ClusterId)
            ?.TryGetAgentConnectionConfig(agentConnectionId.IdValue);
        if (agentCnnConfig is null)
        {
            throw new InvalidOperationException($"Agent connection {agentConnectionId} not found");
        }

        return this.AwareComponentFactory.GetBucketAwareRunner<IDrainSavePendingRecurringScheduleRunner>(agentCnnConfig.TransportConfig.RepositoryTypeId, backgroundAgentWorker);
    }

    public IJobsExecutionRunner NewJobsExecutionRunner(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker,
        AgentConnectionId agentConnectionId,
        string bucketId,
        JobMasterPriority priority)
    {
        var agentJobsDispatcherRepository = agentComponentFactory.GetRepository(agentConnectionId);
        IJobsExecutionRunner jobsExecutionRunner;
        if (agentJobsDispatcherRepository.IsPollingBasedForProcessing)
        {
            var dispatcherService = backgroundAgentWorker.GetClusterAwareService<IAgentJobsDispatcherService>();
            var standardSource = new StandardBucketJobsOnboardingSource(dispatcherService, agentConnectionId, bucketId);
            jobsExecutionRunner = PollingJobsExecutionRunner.Create(backgroundAgentWorker, standardSource);
        }
        else
        { 
            var agentCnnConfig = JobMasterClusterConnectionConfig.TryGet(this.ClusterConnConfig.ClusterId)?.TryGetAgentConnectionConfig(agentConnectionId.IdValue);
            if (agentCnnConfig is null)
            {
                throw new InvalidOperationException($"Agent connection {agentConnectionId} not found");
            }
        
            jobsExecutionRunner = this.AwareComponentFactory.GetBucketAwareRunner<IJobsExecutionRunner>(agentCnnConfig.ExecutionConfig.RepositoryTypeId, backgroundAgentWorker);

        }
        
        jobsExecutionRunner.DefineBucketId(bucketId, priority);
        return jobsExecutionRunner;
    }
    
    public ISavePendingJobsRunner NewSavePendingJobsRunner(
        IJobMasterBackgroundAgentWorker backgroundAgentWorker,
        AgentConnectionId agentConnectionId)
    {
        var agentJobsDispatcherRepository = agentComponentFactory.GetRepository(agentConnectionId);

        if (agentJobsDispatcherRepository.IsPollingBasedForSaving)
        {
            return new PollingSavePendingJobsRunner(backgroundAgentWorker);
        }
        
        var agentCnnConfig = JobMasterClusterConnectionConfig.TryGet(this.ClusterConnConfig.ClusterId)?.TryGetAgentConnectionConfig(agentConnectionId.IdValue);
        if (agentCnnConfig is null)
        {
            throw new InvalidOperationException($"Agent connection {agentConnectionId} not found");
        }
        
        var savePendingJobsRunner = this.AwareComponentFactory.GetBucketAwareRunner<ISavePendingJobsRunner>(agentCnnConfig.TransportConfig.RepositoryTypeId, backgroundAgentWorker);
        return savePendingJobsRunner;
    }

    public ISaveRecurringSchedulerRunner NewSaveRecurringSchedulerRunner(IJobMasterBackgroundAgentWorker backgroundAgentWorker, AgentConnectionId agentConnectionId)
    {
        var agentJobsDispatcherRepository = agentComponentFactory.GetRepository(agentConnectionId);

        if (agentJobsDispatcherRepository.IsPollingBasedForSaving)
        {
            return new PollingSaveRecurringScheduleRunner(backgroundAgentWorker);
        }
        
        var agentCnnConfig = JobMasterClusterConnectionConfig.TryGet(this.ClusterConnConfig.ClusterId)?.TryGetAgentConnectionConfig(agentConnectionId.IdValue);
        if (agentCnnConfig is null)
        {
            throw new InvalidOperationException($"Agent connection {agentConnectionId} not found");
        }
        
        var savePendingJobsRunner = this.AwareComponentFactory.GetBucketAwareRunner<ISaveRecurringSchedulerRunner>(agentCnnConfig.TransportConfig.RepositoryTypeId, backgroundAgentWorker);
        return savePendingJobsRunner;
    }
}
