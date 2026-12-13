using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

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

    public string PushSavePendingJob(JobRecord jobRaw, OperationThrottler? throttler = null)
    {
        ValidateJobAssignedToBucket(jobRaw);

        var repository = GetJobDispatcherRepository(jobRaw.GetAgentConnectionId()!);
        return ResolveTransportThrottler(throttler, jobRaw.GetAgentConnectionId()!).Exec(() => repository.PushSavePendingJob(jobRaw));
    }

    public async Task<string> PushSavePendingJobAsync(JobRecord jobRaw, OperationThrottler? throttler = null)
    {
        ValidateJobAssignedToBucket(jobRaw);

        var repository = GetJobDispatcherRepository(jobRaw.GetAgentConnectionId()!);
        return await ResolveTransportThrottler(throttler, jobRaw.GetAgentConnectionId()!).ExecAsync(() => repository.PushSavePendingJobAsync(jobRaw));
    }

    public async Task<IList<string>> BulkPushSavePendingJobAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, List<JobRecord> jobRawModels, OperationThrottler? throttler = null)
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

    public string PushSavePendingRecur(RecurringScheduleRecord recurringScheduleRaw, OperationThrottler? throttler = null)
    {
        ValidateRecurringScheduleAssignedToBucket(recurringScheduleRaw);

        var repository = GetJobDispatcherRepository(recurringScheduleRaw.GetAgentConnectionId()!);
        return ResolveTransportThrottler(throttler, recurringScheduleRaw.GetAgentConnectionId()!).Exec(() => repository.PushSavePendingRecur(recurringScheduleRaw));
    }

    public async Task<string> PushSavePendingRecurAsync(RecurringScheduleRecord recurringScheduleRaw, OperationThrottler? throttler = null)
    {
        ValidateRecurringScheduleAssignedToBucket(recurringScheduleRaw);

        var repository = GetJobDispatcherRepository(recurringScheduleRaw.GetAgentConnectionId()!);
        return await ResolveTransportThrottler(throttler, recurringScheduleRaw.GetAgentConnectionId()!).ExecAsync(() => repository.PushSavePendingRecurAsync(recurringScheduleRaw));
    }

    public async Task<string> PushForProcessingAsync(JobRecord jobRaw, OperationThrottler? throttler = null)
    {
        ValidateJobAssignedToBucket(jobRaw);

        var repository = GetJobDispatcherRepository(jobRaw.GetAgentConnectionId()!);
        return await ResolveExecutionThrottler(throttler, jobRaw.GetAgentConnectionId()!).ExecAsync(() => repository.PushForProcessingAsync(jobRaw));
    }

    public async Task<IList<string>> BulkPushForProcessingAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, List<JobRecord> jobRawModels, OperationThrottler? throttler = null)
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

    public async Task<IList<JobRecord>> PullForProcessingAsync(AgentConnectionIdRecord agentConnectionId, string bucketId,
        int numberOfJobs, DateTime? scheduleTo, OperationThrottler? throttler = null)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        return await ResolveExecutionThrottler(throttler, agentConnectionId).ExecAsync(() => repository.PullForProcessingAsync(bucketId, numberOfJobs, scheduleTo));
    }

    public async Task<IList<(JobRecord Job, string AckKey)>> LeaseSavePendingJobsAsync(AgentConnectionIdRecord agentConnectionId,
        string bucketId, int numberOfJobs, TimeSpan lease, OperationThrottler? throttler = null)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        return await ResolveTransportThrottler(throttler, agentConnectionId).ExecAsync(() => repository.LeaseSavePendingJobsAsync(bucketId, numberOfJobs, lease));
    }

    public async Task AckSavePendingJobsAsync(AgentConnectionIdRecord agentConnectionId,
        string bucketId, IList<string> ackKeys, OperationThrottler? throttler = null)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        await ResolveTransportThrottler(throttler, agentConnectionId).ExecAsync(() => repository.AckSavePendingJobsAsync(bucketId, ackKeys));
    }

    public async Task<IList<(RecurringScheduleRecord Schedule, string AckKey)>> LeaseSavePendingRecurAsync(
        AgentConnectionIdRecord agentConnectionId, string bucketId, int numberOfSchedules, TimeSpan lease, OperationThrottler? throttler = null)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        return await ResolveTransportThrottler(throttler, agentConnectionId).ExecAsync(() => repository.LeaseSavePendingRecurAsync(bucketId, numberOfSchedules, lease));
    }

    public async Task AckSavePendingRecurAsync(
        AgentConnectionIdRecord agentConnectionId, string bucketId, IList<string> ackKeys, OperationThrottler? throttler = null)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        await ResolveTransportThrottler(throttler, agentConnectionId).ExecAsync(() => repository.AckSavePendingRecurAsync(bucketId, ackKeys));
    }

    public async Task<bool> HasJobsAsync(AgentConnectionIdRecord agentConnectionId, string bucketId)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        return await ExecBucketLifecycleAsync(agentConnectionId, () => repository.HasJobsAsync(bucketId));
    }

    public async Task CreateBucketAsync(AgentConnectionIdRecord agentConnectionId, string bucketId)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        await ExecBucketLifecycleAsync(agentConnectionId, () => repository.CreateBucketAsync(bucketId));
    }

    public async Task DestroyBucketAsync(AgentConnectionIdRecord agentConnectionId, string bucketId)
    {
        var repository = GetJobDispatcherRepository(agentConnectionId);
        await ExecBucketLifecycleAsync(agentConnectionId, () => repository.DestroyBucketAsync(bucketId));
    }

    private static async Task<T> ExecBucketLifecycleAsync<T>(AgentConnectionIdRecord agentConnectionId, Func<Task<T>> func)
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

    private static async Task ExecBucketLifecycleAsync(AgentConnectionIdRecord agentConnectionId, Func<Task> func)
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

    private IAgentJobsDispatcherRepository GetJobDispatcherRepository(AgentConnectionIdRecord agentConnectionId)
    {
        return agentComponentFactory.GetRepository(agentConnectionId);
    }

    // Every dispatcher call (scheduling and internal-process alike) defaults to this same
    // internal-process, per-agent-connection throttler unless a caller passes its own -- e.g.
    // JobMasterSchedulerClusterAware passes an unbounded throttler explicitly, since it's always
    // external-facing and shouldn't be artificially gated by app-level throttling.
    // For hybrid connections, transport and execution calls resolve their own role-specific throttlers.
    private OperationThrottler ResolveTransportThrottler(OperationThrottler? throttler, AgentConnectionIdRecord agentConnectionId)
    {
        return throttler ?? OperationThrottlerSettingsFactory.GetInternalAgentTransportThrottler(agentConnectionId.IdValue);
    }

    private OperationThrottler ResolveExecutionThrottler(OperationThrottler? throttler, AgentConnectionIdRecord agentConnectionId)
    {
        return throttler ?? OperationThrottlerSettingsFactory.GetInternalAgentExecutionThrottler(agentConnectionId.IdValue);
    }

    private void ValidateJobAssignedToBucket(JobRecord jobRaw)
    {
        if (!jobRaw.GetAgentConnectionId().IsNotNullAndValid() ||
            string.IsNullOrEmpty(jobRaw.BucketId) ||
            string.IsNullOrEmpty(jobRaw.AgentWorkerId) ||
            !jobRaw.GetHostId().IsNotNullAndValid())
        {
            throw new InvalidOperationException(
                "Job is not fully assigned to a bucket. AgentConnectionId, BucketId, AgentWorkerId, and HostId are required.");
        }
    }
    
    private void ValidateRecurringScheduleAssignedToBucket(RecurringScheduleRecord recurringScheduleRaw)
    {
        if (!recurringScheduleRaw.GetAgentConnectionId().IsNotNullAndValid() ||
            string.IsNullOrEmpty(recurringScheduleRaw.BucketId) ||
            string.IsNullOrEmpty(recurringScheduleRaw.AgentWorkerId) ||
            !recurringScheduleRaw.GetHostId().IsNotNullAndValid())
        {
            throw new InvalidOperationException(
                "Recurring schedule is not assigned to a bucket. AgentConnectionId and BucketId are required.");
        }
    }
}
