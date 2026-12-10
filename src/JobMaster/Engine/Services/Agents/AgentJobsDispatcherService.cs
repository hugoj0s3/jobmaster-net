using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.Logs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Ioc.Markups;

namespace JobMaster.Engine.Services.Agents;

internal class AgentJobsDispatcherService : JobMasterClusterAwareComponent, IAgentJobsDispatcherService
{
    private IAgentComponentFactory agentComponentFactory = null!;

    private readonly IJobMasterLogger logger;

    public AgentJobsDispatcherService(
        JobMasterClusterConnectionConfig clusterConnectionConfig,
        IAgentComponentFactory agentComponentFactory,
        IJobMasterLogger logger) : base(clusterConnectionConfig)
    {
        this.agentComponentFactory = agentComponentFactory;
        this.logger = logger;
    }

    public string PushSavePendingJob(JobRawModel jobRaw, OperationThrottler? throttler = null)
    {
        ValidateJobAssignedToBucket(jobRaw);

        var repository = GetJobDispatcherRepository(jobRaw.AgentConnectionId!);
        return ResolveTransportThrottler(throttler, jobRaw.AgentConnectionId!).Exec(() => repository.PushSavePendingJob(jobRaw));
    }

    public async Task<string> PushSavePendingJobAsync(JobRawModel jobRaw, OperationThrottler? throttler = null)
    {
        ValidateJobAssignedToBucket(jobRaw);

        var repository = GetJobDispatcherRepository(jobRaw.AgentConnectionId!);
        return await ResolveTransportThrottler(throttler, jobRaw.AgentConnectionId!).ExecAsync(() => repository.PushSavePendingJobAsync(jobRaw));
    }

    public async Task<IList<string>> BulkPushSavePendingJobAsync(AgentConnectionId agentConnectionId, string bucketId, List<JobRawModel> jobRawModels, OperationThrottler? throttler = null)
    {
        if (jobRawModels.Count == 0)
        {
            return new List<string>();
        }

        foreach (var jobRawModel in jobRawModels)
        {
            ValidateJobAssignedToBucket(jobRawModel);
        }

        var repository = GetJobDispatcherRepository(agentConnectionId);

        logger.Debug($"Bulk scheduling jobs. partition size: {jobRawModels.Count} for bucket {bucketId}",
            JobMasterLogCategory.Job, jobRawModels[0].Id);
        return await ResolveTransportThrottler(throttler, agentConnectionId).ExecAsync(() => repository.BulkPushSavePendingJobAsync(bucketId, jobRawModels));
    }

    public string PushSavePendingRecur(RecurringScheduleRawModel recurringScheduleRaw, OperationThrottler? throttler = null)
    {
        ValidateRecurringScheduleAssignedToBucket(recurringScheduleRaw);

        var repository = GetJobDispatcherRepository(recurringScheduleRaw.AgentConnectionId!);
        return ResolveTransportThrottler(throttler, recurringScheduleRaw.AgentConnectionId!).Exec(() => repository.PushSavePendingRecur(recurringScheduleRaw));
    }

    public async Task<string> PushSavePendingRecurAsync(RecurringScheduleRawModel recurringScheduleRaw, OperationThrottler? throttler = null)
    {
        ValidateRecurringScheduleAssignedToBucket(recurringScheduleRaw);

        var repository = GetJobDispatcherRepository(recurringScheduleRaw.AgentConnectionId!);
        return await ResolveTransportThrottler(throttler, recurringScheduleRaw.AgentConnectionId!).ExecAsync(() => repository.PushSavePendingRecurAsync(recurringScheduleRaw));
    }

    public async Task<string> PushForProcessingAsync(JobRawModel jobRaw, OperationThrottler? throttler = null)
    {
        ValidateJobAssignedToBucket(jobRaw);

        var repository = GetJobDispatcherRepository(jobRaw.AgentConnectionId!);
        return await ResolveExecutionThrottler(throttler, jobRaw.AgentConnectionId!).ExecAsync(() => repository.PushForProcessingAsync(jobRaw));
    }

    public async Task<IList<string>> BulkPushForProcessingAsync(AgentConnectionId agentConnectionId, string bucketId, List<JobRawModel> jobRawModels, OperationThrottler? throttler = null)
    {
        if (jobRawModels.Count == 0)
        {
            return new List<string>();
        }

        foreach (var jobRawModel in jobRawModels)
        {
            ValidateJobAssignedToBucket(jobRawModel);
        }

        var repository = GetJobDispatcherRepository(agentConnectionId);

        logger.Debug($"Bulk dispatching jobs for processing. partition size: {jobRawModels.Count} for bucket {bucketId}",
            JobMasterLogCategory.Job, jobRawModels[0].Id);
        return await ResolveExecutionThrottler(throttler, agentConnectionId).ExecAsync(() => repository.BulkPushForProcessingAsync(bucketId, jobRawModels));
    }

    public async Task<IList<JobRawModel>> PullForProcessingAsync(AgentConnectionId agentConnectionId, string bucketId,
        int numberOfJobs, DateTime? scheduleTo, OperationThrottler? throttler = null)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        return await ResolveExecutionThrottler(throttler, agentConnectionId).ExecAsync(() => repository.PullForProcessingAsync(bucketId, numberOfJobs, scheduleTo));
    }

    public async Task<IList<(JobRawModel Job, string AckKey)>> LeaseSavePendingJobsAsync(AgentConnectionId agentConnectionId,
        string bucketId, int numberOfJobs, TimeSpan lease, OperationThrottler? throttler = null)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        return await ResolveTransportThrottler(throttler, agentConnectionId).ExecAsync(() => repository.LeaseSavePendingJobsAsync(bucketId, numberOfJobs, lease));
    }

    public async Task AckSavePendingJobsAsync(AgentConnectionId agentConnectionId,
        string bucketId, IList<string> ackKeys, OperationThrottler? throttler = null)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        await ResolveTransportThrottler(throttler, agentConnectionId).ExecAsync(() => repository.AckSavePendingJobsAsync(bucketId, ackKeys));
    }

    public async Task<IList<(RecurringScheduleRawModel Schedule, string AckKey)>> LeaseSavePendingRecurAsync(
        AgentConnectionId agentConnectionId, string bucketId, int numberOfSchedules, TimeSpan lease, OperationThrottler? throttler = null)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        return await ResolveTransportThrottler(throttler, agentConnectionId).ExecAsync(() => repository.LeaseSavePendingRecurAsync(bucketId, numberOfSchedules, lease));
    }

    public async Task AckSavePendingRecurAsync(
        AgentConnectionId agentConnectionId, string bucketId, IList<string> ackKeys, OperationThrottler? throttler = null)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        await ResolveTransportThrottler(throttler, agentConnectionId).ExecAsync(() => repository.AckSavePendingRecurAsync(bucketId, ackKeys));
    }

    public async Task<bool> HasJobsAsync(AgentConnectionId agentConnectionId, string bucketId)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        return await ExecBucketLifecycleAsync(agentConnectionId, () => repository.HasJobsAsync(bucketId));
    }

    public async Task CreateBucketAsync(AgentConnectionId agentConnectionId, string bucketId)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        await ExecBucketLifecycleAsync(agentConnectionId, () => repository.CreateBucketAsync(bucketId));
    }

    public async Task DestroyBucketAsync(AgentConnectionId agentConnectionId, string bucketId)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        await ExecBucketLifecycleAsync(agentConnectionId, () => repository.DestroyBucketAsync(bucketId));
    }

    private static async Task<T> ExecBucketLifecycleAsync<T>(AgentConnectionId agentConnectionId, Func<Task<T>> func)
    {
        var id = agentConnectionId.IdValue;
        var bucketLifecycleThrottler = OperationThrottlerSettingsFactory.GetBucketLifecycleThrottler(id);
        var transportThrottler = OperationThrottlerSettingsFactory.GetInternalAgentTransportThrottler(id);
        var executionThrottler = OperationThrottlerSettingsFactory.GetInternalAgentExecutionThrottler(id);
        
        return await bucketLifecycleThrottler.ExecAsync(async () =>
        {
            await transportThrottler.WaitForCapacityAsync();
            await executionThrottler.WaitForCapacityAsync();
            return await func();
        });
    }

    private static async Task ExecBucketLifecycleAsync(AgentConnectionId agentConnectionId, Func<Task> func)
    {
        await ExecBucketLifecycleAsync(agentConnectionId, async () =>
        {
            await func();
            return true;
        });
    }

    // These touch both legs, so they don't hold a transport or execution slot: one at a time per connection
    // (single-slot throttler), and inside it wait while either store is at capacity. Never nested on one
    // semaphore, so a single connection (transport == execution throttler) is safe.
    internal static async Task<T> ExecBucketLifecycleAsync<T>(
        OperationThrottler bucketLifecycleThrottler,
        OperationThrottler transportThrottler,
        OperationThrottler executionThrottler,
        Func<Task<T>> func)
    {
        return await bucketLifecycleThrottler.ExecAsync(async () =>
        {
            await transportThrottler.WaitForCapacityAsync();
            await executionThrottler.WaitForCapacityAsync();
            return await func();
        });
    }

    private IAgentJobsDispatcherRepository GetJobDispatcherRepository(AgentConnectionId agentConnectionId)
    {
        return agentComponentFactory.GetRepository(agentConnectionId);
    }

    // Every dispatcher call (scheduling and internal-process alike) defaults to this same
    // internal-process, per-agent-connection throttler unless a caller passes its own -- e.g.
    // JobMasterSchedulerClusterAware passes an unbounded throttler explicitly, since it's always
    // external-facing and shouldn't be artificially gated by app-level throttling.
    // For hybrid connections, transport and execution calls resolve their own role-specific throttlers.
    private OperationThrottler ResolveTransportThrottler(OperationThrottler? throttler, AgentConnectionId agentConnectionId)
    {
        return throttler ?? OperationThrottlerSettingsFactory.GetInternalAgentTransportThrottler(agentConnectionId.IdValue);
    }

    private OperationThrottler ResolveExecutionThrottler(OperationThrottler? throttler, AgentConnectionId agentConnectionId)
    {
        return throttler ?? OperationThrottlerSettingsFactory.GetInternalAgentExecutionThrottler(agentConnectionId.IdValue);
    }

    private void ValidateJobAssignedToBucket(JobRawModel jobRaw)
    {
        if (!jobRaw.AgentConnectionId.IsNotNullAndValid() ||
            string.IsNullOrEmpty(jobRaw.BucketId) ||
            string.IsNullOrEmpty(jobRaw.AgentWorkerId) ||
            !jobRaw.HostId.IsNotNullAndValid())
        {
            throw new InvalidOperationException(
                "Job is not fully assigned to a bucket. AgentConnectionId, BucketId, AgentWorkerId, and HostId are required.");
        }
    }
    
    private void ValidateRecurringScheduleAssignedToBucket(RecurringScheduleRawModel recurringScheduleRaw)
    {
        if (!recurringScheduleRaw.AgentConnectionId.IsNotNullAndValid() ||
            string.IsNullOrEmpty(recurringScheduleRaw.BucketId) ||
            string.IsNullOrEmpty(recurringScheduleRaw.AgentWorkerId) ||
            !recurringScheduleRaw.HostId.IsNotNullAndValid())
        {
            throw new InvalidOperationException(
                "Recurring schedule is not assigned to a bucket. AgentConnectionId and BucketId are required.");
        }
    }
}
