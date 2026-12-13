using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Services.Agent;

/// <summary>
/// The message methods take an optional <see cref="OperationThrottler"/>. Leave it null to use the
/// dispatcher's own internal-process throttler (the existing per-agent-connection limiter) --
/// pass one explicitly to override it, e.g. an unbounded throttler for a caller that is always
/// external-facing and shouldn't be artificially gated by app-level throttling (see
/// <c>JobMasterSchedulerClusterAware</c>). The bucket operations (<c>HasJobsAsync</c>,
/// <c>CreateBucketAsync</c>, <c>DestroyBucketAsync</c>) always use the per-connection bucket throttler.
/// </summary>
internal interface IAgentJobsDispatcherService : IJobMasterClusterAwareService
{
    string PushSavePendingJob(JobRecord jobRaw, OperationThrottler? throttler = null);

    Task<string> PushSavePendingJobAsync(JobRecord jobRaw, OperationThrottler? throttler = null);

    Task<IList<string>> BulkPushSavePendingJobAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, List<JobRecord> jobRawModels, OperationThrottler? throttler = null);
    Task<IList<string>> BulkPushForProcessingAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, List<JobRecord> jobRawModels, OperationThrottler? throttler = null);

    string PushSavePendingRecur(RecurringScheduleRecord recurringScheduleRaw, OperationThrottler? throttler = null);

    Task<string> PushSavePendingRecurAsync(RecurringScheduleRecord recurringScheduleRaw, OperationThrottler? throttler = null);

    Task<string> PushForProcessingAsync(JobRecord jobRaw, OperationThrottler? throttler = null);

    Task<IList<JobRecord>> PullForProcessingAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, int numberOfJobs, DateTime? scheduleTo, OperationThrottler? throttler = null);

    /// <summary>
    /// Leases pending-save jobs: the first half of lease + ack, explained on
    /// <see cref="Repositories.Agent.IAgentJobsDispatcherRepository.LeaseSavePendingJobsAsync"/>. Ack them with
    /// <see cref="AckSavePendingJobsAsync"/> once on master; an unacked one is leased again after its lease.
    /// </summary>
    Task<IList<(JobRecord Job, string AckKey)>> LeaseSavePendingJobsAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, int numberOfJobs, TimeSpan lease, OperationThrottler? throttler = null);

    /// <summary>
    /// Acks leased jobs (removes their messages): the second half of <see cref="LeaseSavePendingJobsAsync"/>. Only
    /// for jobs now on master.
    /// </summary>
    Task AckSavePendingJobsAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, IList<string> ackKeys, OperationThrottler? throttler = null);

    /// <summary>
    /// Leases pending-save recurring schedules: lease + ack as for <see cref="LeaseSavePendingJobsAsync"/>, acked
    /// with <see cref="AckSavePendingRecurAsync"/>.
    /// </summary>
    Task<IList<(RecurringScheduleRecord Schedule, string AckKey)>> LeaseSavePendingRecurAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, int numberOfSchedules, TimeSpan lease, OperationThrottler? throttler = null);

    /// <summary>
    /// Acks leased recurring schedules (removes their messages): the second half of
    /// <see cref="LeaseSavePendingRecurAsync"/>. Only for schedules now on master.
    /// </summary>
    Task AckSavePendingRecurAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, IList<string> ackKeys, OperationThrottler? throttler = null);

    Task<bool> HasJobsAsync(AgentConnectionIdRecord agentConnectionId, string bucketId);

    Task CreateBucketAsync(AgentConnectionIdRecord agentConnectionId, string bucketId);

    Task DestroyBucketAsync(AgentConnectionIdRecord agentConnectionId, string bucketId);
}