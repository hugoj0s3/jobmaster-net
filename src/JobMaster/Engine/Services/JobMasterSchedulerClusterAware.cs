using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Models;
using System;
using System.Collections.Concurrent;
using System.Threading;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Utils.Extensions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Scheduling;
using JobMaster.Extensibility;

namespace JobMaster.Engine.Services;

internal class JobMasterSchedulerClusterAware : JobMasterClusterAwareComponent, IJobMasterSchedulerClusterAware   
{
    private IAgentJobsDispatcherService agentJobsDispatcherService = null!;
    private IMasterBucketsService masterBucketsService = null!;
    private IMasterJobsService masterJobsService = null!;
    private IMasterRecurringSchedulesService masterRecurringSchedulesService = null!;
    private IMasterDistributedLockerService masterDistributedLockerService = null!;
    private IMasterClusterConfigurationService masterClusterConfigurationService = null!;
    private readonly IMasterSignalService signalService;
    private readonly IJobMasterLogger logger;
    private readonly RetryVersionConflictPolicy retryVersionConflictPolicy;

    private JobMasterLockKeys lockKeys = null!;

    public JobMasterSchedulerClusterAware(
        JobMasterClusterConnectionConfig clusterConnConfig,
        IAgentJobsDispatcherService agentJobsDispatcherService,
        IMasterBucketsService masterBucketsService,
        IMasterJobsService masterJobsService,
        IMasterRecurringSchedulesService masterRecurringSchedulesService,
        IMasterDistributedLockerService masterDistributedLockerService,
        IMasterClusterConfigurationService masterClusterConfigurationService,
        IMasterSignalService signalService,
        IJobMasterLogger logger,
        IClusterStorageExceptionClassifier exceptionClassifier) : base(clusterConnConfig)
    {
        this.agentJobsDispatcherService = agentJobsDispatcherService;
        this.masterBucketsService = masterBucketsService;
        this.masterJobsService = masterJobsService;
        this.masterRecurringSchedulesService = masterRecurringSchedulesService;
        this.masterDistributedLockerService = masterDistributedLockerService;
        this.masterClusterConfigurationService = masterClusterConfigurationService;
        this.signalService = signalService;
        this.logger = logger;
        retryVersionConflictPolicy = new RetryVersionConflictPolicy(exceptionClassifier.Classify, TimeSpan.FromMilliseconds(100), maxRetryCount: 3);

        lockKeys = JobMasterLockKeys.For(clusterConnConfig.ClusterId);
    }
    
    public async Task<BucketRecord?> ScheduleAsync(JobRecord rawModel)
    {
        var config = masterClusterConfigurationService.Get();
        if (config?.ClusterMode == ClusterConfigurationRecordMode.Archived)
        {
            throw new InvalidOperationException("Cluster mode is archived");
        }

        EnforceSizeLimit(rawModel);

        var bucket = await GetBucketAvailableForJobAsync(rawModel);

        if (config?.ClusterMode == ClusterConfigurationRecordMode.Migrating || bucket == null || string.IsNullOrEmpty(bucket.AgentWorkerId))
        {
            rawModel.MarkAsHeldOnMaster();
            await masterJobsService.AddAsync(rawModel);
            return null;
        }

        rawModel.AssignSavePendingJobToBucket(bucket);
        await agentJobsDispatcherService.PushSavePendingJobAsync(rawModel, SchedulingThrottlerFor(bucket.GetAgentConnectionId()));
        return bucket;
    }

    public async Task<JobRecord> ScheduleJobAsync(JobScheduleRequestRecord request)
    {
        var job = NewJob(request);
        JobScheduleChecks.EnsureValidValues(job);
        JobScheduleChecks.EnsurePriorityEnabled(job);

        await ScheduleAsync(job);
        return job;
    }

    public async Task<RecurringScheduleRecord> ScheduleRecurringAsync(RecurringScheduleRequestRecord request)
    {
        var schedule = NewRecurringSchedule(request);
        JobScheduleChecks.EnsureValidValues(schedule);
        JobScheduleChecks.EnsurePriorityEnabled(schedule);

        await ScheduleAsync(schedule);
        return schedule;
    }

    // Built like the app scheduler's Recurring(JobDefinitionConfig, expressionTypeId, ...): values left out stay null.
    private RecurringScheduleRecord NewRecurringSchedule(RecurringScheduleRequestRecord request)
    {
        if (string.IsNullOrWhiteSpace(request.JobDefinitionId))
        {
            throw new ArgumentException("JobDefinitionId is required.");
        }

        var expression = RecurrenceExprCompilers.Compile(request.ExpressionTypeId, request.Expression);
        var msgData = new MessageData(request.MsgData ?? new Dictionary<string, object?>());
        var metadata = new Metadata(request.Metadata ?? new Dictionary<string, object?>());
        var priority = request.Priority?.ToPublic();

        var schedule = RecurringSchedule.New(
            ClusterConnConfig.ClusterId,
            request.JobDefinitionId,
            msgData,
            expression,
            priority,
            request.Timeout,
            request.MaxNumberOfRetries,
            metadata,
            RecurringScheduleType.Dynamic,
            staticDefinitionId: null,
            request.StartAfter,
            request.EndBefore,
            request.WorkerLane);
        return schedule.ToModel();
    }

    // Built like the app scheduler's OnceAt(JobDefinitionConfig, ...), with every value given.
    private JobRecord NewJob(JobScheduleRequestRecord request)
    {
        var clusterId = ClusterConnConfig.ClusterId;
        var metadata = new Metadata(request.Metadata ?? new Dictionary<string, object?>());
        var config = new JobDefinitionConfig(
            request.JobDefinitionId,
            clusterId: clusterId,
            priority: request.Priority.ToPublic(),
            workerLane: request.WorkerLane,
            timeout: request.Timeout,
            maxNumberOfRetries: request.MaxNumberOfRetries,
            metadata: metadata);
        var msgData = new MessageData(request.MsgData ?? new Dictionary<string, object?>());
        var masterConfig = masterClusterConfigurationService.Get();

        var job = Job.New(
            clusterId,
            config,
            msgData,
            request.ScheduledAt,
            triggerSourceType: JobTriggerSourceType.Once,
            masterConfig: masterConfig);
        return job.ToModel();
    }

    public async Task BulkScheduleAsync(List<JobRecord> rawModels)
    {
        var config = masterClusterConfigurationService.Get();
        if (config?.ClusterMode == ClusterConfigurationRecordMode.Archived)
        {
            throw new InvalidOperationException("Cluster mode is archived");
        }

        // Validate the whole batch up front — no side effects yet — so one oversized job
        // fails the entire call before anything is written or dispatched.
        foreach (var jobRawModel in rawModels)
        {
            EnforceSizeLimit(jobRawModel);
        }

        var jobsToSave = new List<JobRecord>();
        // Assign to bucket first.
        foreach (var jobRawModel in rawModels)
        {
            var bucket = await GetBucketAvailableForJobAsync(jobRawModel);
            if (config?.ClusterMode == ClusterConfigurationRecordMode.Migrating || bucket == null || string.IsNullOrEmpty(bucket.AgentWorkerId))
            {
                jobRawModel.MarkAsHeldOnMaster();
                await masterJobsService.AddAsync(jobRawModel);
                continue;
            }

            jobRawModel.AssignSavePendingJobToBucket(bucket);
            jobsToSave.Add(jobRawModel);
        }

        foreach (var bucketGroup in jobsToSave.GroupBy(j => j.BucketId!))
        {
            var bucketId = bucketGroup.Key;
            var bucketJobs = bucketGroup.ToList();
            var agentConnectionId = bucketJobs[0].GetAgentConnectionId()!;
            var maxBatchSize = OperationThrottlerSettingsFactory.GetAgentTransportMaxBatchSize(agentConnectionId.IdValue);
            foreach (var partition in bucketJobs.Partition(maxBatchSize))
            {
                var partitionJobs = partition.ToList();
                logger.Debug($"Bulk scheduling jobs. partition size: {partitionJobs.Count} for bucket {bucketId}",
                    JobMasterLogCategory.Job, partitionJobs.First().Id);
                await agentJobsDispatcherService.BulkPushSavePendingJobAsync(agentConnectionId, bucketId, partitionJobs,
                    SchedulingThrottlerFor(agentConnectionId));
            }
        }
    }

    public BucketRecord? Schedule(RecurringScheduleRecord rawModel)
    {
        var config = masterClusterConfigurationService.Get();
        if (config?.ClusterMode == ClusterConfigurationRecordMode.Archived)
        {
            throw new InvalidOperationException("Cluster mode is archived");
        }

        EnforceSizeLimit(rawModel);

        var bucket = GetBucketAvailableForJob(rawModel);

        if (config?.ClusterMode == ClusterConfigurationRecordMode.Migrating || bucket == null || string.IsNullOrEmpty(bucket.AgentWorkerId))
        {
            rawModel.Active();
            masterRecurringSchedulesService.Add(rawModel);
            return null;
        }

        rawModel.AssignPendingRecurringScheduleToBucket(bucket);
        agentJobsDispatcherService.PushSavePendingRecur(rawModel, SchedulingThrottlerFor(bucket.GetAgentConnectionId()));
        return bucket;
    }

    public BucketRecord? Schedule(JobRecord job)
    {
        var config = masterClusterConfigurationService.Get();
        if (config?.ClusterMode == ClusterConfigurationRecordMode.Archived)
        {
            throw new InvalidOperationException("Cluster mode is archived");
        }

        EnforceSizeLimit(job);

        var bucket = GetBucketAvailableForJob(job);

        if (config?.ClusterMode == ClusterConfigurationRecordMode.Migrating || bucket == null || string.IsNullOrEmpty(bucket.AgentWorkerId))
        {
            job.MarkAsHeldOnMaster();
            masterJobsService.Add(job);
            return null;
        }

        job.AssignSavePendingJobToBucket(bucket);
        agentJobsDispatcherService.PushSavePendingJob(job, SchedulingThrottlerFor(bucket.GetAgentConnectionId()));
        return bucket;
    }

    public async Task<BucketRecord?> ScheduleAsync(RecurringScheduleRecord rawModel)
    {
        var config = masterClusterConfigurationService.Get();
        if (config?.ClusterMode == ClusterConfigurationRecordMode.Archived)
        {
            throw new InvalidOperationException("Cluster mode is archived");
        }

        EnforceSizeLimit(rawModel);

        var bucket = await GetBucketAvailableForJobAsync(rawModel);
        if (config?.ClusterMode == ClusterConfigurationRecordMode.Migrating || bucket == null || string.IsNullOrEmpty(bucket.AgentWorkerId))
        {
            rawModel.Active();
            await masterRecurringSchedulesService.AddAsync(rawModel);
            return null;
        }

        rawModel.AssignPendingRecurringScheduleToBucket(bucket);
        await agentJobsDispatcherService.PushSavePendingRecurAsync(rawModel, SchedulingThrottlerFor(bucket.GetAgentConnectionId()));
        return bucket;
    }

    public async Task ConfirmJobsOnMasterAsync(IList<JobRecord> jobs)
    {
        var config = masterClusterConfigurationService.GetFresh();
        if (config?.ClusterMode == ClusterConfigurationRecordMode.Archived)
        {
            throw new InvalidOperationException("Cluster mode is archived");
        }

        // Held on master, not PendingSave: if this insert beats the agent's save, the agent sees a duplicate and
        // drops its message, so master's assign runner (OnMaster only) must be able to pick the row up.
        foreach (var job in jobs)
        {
            job.MarkAsHeldOnMaster();
        }

        // Inserted now or already on master (e.g. the agent saved it first) is confirmed; anything else isn't.
        var unConfirmed = new List<Guid>();
        var maxBatchSize = OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(ClusterConnConfig.ClusterId);
        foreach (var partition in jobs.Partition(maxBatchSize))
        {
            var result = await masterJobsService.BulkInsertIfNotExistsAsync(partition.ToList());
            unConfirmed.AddRange(result[BulkInsertStatus.Unknown]);
        }

        if (unConfirmed.Count > 0)
        {
            throw new InvalidOperationException(
                $"{unConfirmed.Count} job(s) could not be saved on master: {string.Join(", ", unConfirmed.Select(id => id.ToBase64()))}. Calling ConfirmOnMasterAsync again is safe.");
        }
    }

    public async Task ConfirmRecurringSchedulesOnMasterAsync(IList<RecurringScheduleRecord> schedules)
    {
        var config = masterClusterConfigurationService.GetFresh();
        if (config?.ClusterMode == ClusterConfigurationRecordMode.Archived)
        {
            throw new InvalidOperationException("Cluster mode is archived");
        }

        foreach (var schedule in schedules)
        {
            schedule.Active();
        }

        // Same rule as ConfirmJobsOnMasterAsync.
        var unConfirmed = new List<Guid>();
        var maxBatchSize = OperationThrottlerSettingsFactory.GetMasterMaxBatchSize(ClusterConnConfig.ClusterId);
        foreach (var partition in schedules.Partition(maxBatchSize))
        {
            var result = await masterRecurringSchedulesService.BulkInsertIfNotExistsAsync(partition.ToList());
            unConfirmed.AddRange(result[BulkInsertStatus.Unknown]);
        }

        if (unConfirmed.Count > 0)
        {
            throw new InvalidOperationException(
                $"{unConfirmed.Count} recurring schedule(s) could not be saved on master: {string.Join(", ", unConfirmed.Select(id => id.ToBase64()))}. Calling ConfirmOnMasterAsync again is safe.");
        }
    }

    // No archived check: a cancelled row is final, which an archived cluster may hold.
    public async Task<bool> InsertCancelledJobAsync(JobRecord job)
    {
        // Final status: the agent's later save sees a duplicate and drops its message, so it never runs.
        job.MarkAsCancelledBeforeSave();
        var result = await masterJobsService.BulkInsertIfNotExistsAsync(new List<JobRecord> { job });
        return result[BulkInsertStatus.Inserted].Contains(job.Id);
    }

    public async Task<bool> InsertCancelledRecurringScheduleAsync(RecurringScheduleRecord schedule)
    {
        if (!schedule.TryToCancel())
        {
            return false;
        }

        var result = await masterRecurringSchedulesService.BulkInsertIfNotExistsAsync(new List<RecurringScheduleRecord> { schedule });
        return result[BulkInsertStatus.Inserted].Contains(schedule.Id);
    }

    // Cancel and reschedule are a read, a rule check, then a versioned write. Another writer in between (the planner
    // planning a new schedule, a runner moving a job, another process cancelling it) makes the write a version
    // conflict: the whole read-check-write runs again, so the rule decides on the item's current state
    // (retryVersionConflictPolicy).

    public async Task<bool> CancelJobAsync(Guid jobId)
    {
        return await retryVersionConflictPolicy.ExecAsync(async () =>
        {
            var jobEntity = await masterJobsService.GetAsync(jobId);
            if (jobEntity == null)
            {
                return false;
            }

            if (!jobEntity.TryToCancel())
            {
                return false;
            }

            await masterJobsService.UpdateAsync(jobEntity);
            return true;
        });
    }

    public bool CancelJob(Guid jobId)
    {
        return retryVersionConflictPolicy.Exec(() =>
        {
            var jobEntity = masterJobsService.Get(jobId);
            if (jobEntity == null)
            {
                return false;
            }

            if (!jobEntity.TryToCancel())
            {
                return false;
            }

            masterJobsService.Update(jobEntity);
            return true;
        });
    }

    // Abort is for a job too late to cancel and not ended (CanAbort); one that can still be cancelled is NotAccepted, so
    // the caller cancels it. Nothing is written to the job, so no version retry: the signal is the request, and the
    // engine holding the job checks it against the job (its ScheduledAt) before acting. A signal already pending for the
    // job means the abort is already requested: still Accepted.
    public async Task<JobAbortRecordResult> TryAbortJobAsync(Guid jobId)
    {
        var job = await masterJobsService.GetAsync(jobId);
        if (job == null)
        {
            return JobAbortRecordResult.NotFound;
        }

        if (!job.CanAbort())
        {
            return JobAbortRecordResult.NotAccepted;
        }

        var resourceId = JobAbortSignals.ResourceId(job.Id);
        var data = JobAbortSignals.Data(job.ScheduledAt);
        await signalService.SendAsync(SignalType.JobAbort, resourceId, data);
        return JobAbortRecordResult.Accepted;
    }

    public JobAbortRecordResult TryAbortJob(Guid jobId)
    {
        var job = masterJobsService.Get(jobId);
        if (job == null)
        {
            return JobAbortRecordResult.NotFound;
        }

        if (!job.CanAbort())
        {
            return JobAbortRecordResult.NotAccepted;
        }

        var resourceId = JobAbortSignals.ResourceId(job.Id);
        var data = JobAbortSignals.Data(job.ScheduledAt);
        signalService.Send(SignalType.JobAbort, resourceId, data);
        return JobAbortRecordResult.Accepted;
    }

    public async Task<bool> CancelRecurringAsync(Guid recurringScheduleId)
    {
        return await retryVersionConflictPolicy.ExecAsync(async () =>
        {
            var recurringScheduleEntity = await masterRecurringSchedulesService.GetAsync(recurringScheduleId);
            if (recurringScheduleEntity == null)
            {
                return false;
            }

            if (!recurringScheduleEntity.TryToCancel())
            {
                return false;
            }

            await masterRecurringSchedulesService.UpdateAsync(recurringScheduleEntity);
            return true;
        });
    }

    public bool CancelRecurring(Guid recurringScheduleId)
    {
        return retryVersionConflictPolicy.Exec(() =>
        {
            var recurringScheduleEntity = masterRecurringSchedulesService.Get(recurringScheduleId);
            if (recurringScheduleEntity == null)
            {
                return false;
            }

            if (!recurringScheduleEntity.TryToCancel())
            {
                return false;
            }

            masterRecurringSchedulesService.Update(recurringScheduleEntity);
            return true;
        });
    }

    // An abort still pending is for the run that ended (never handled). Deleted before the save, so it can't block an
    // abort of the new run: SendAsync doesn't replace a pending signal.
    private const string RescheduledAbortSignalReason = "the job was rescheduled; the abort was for its previous run";

    public async Task<bool> RescheduleAsync(Guid jobId, DateTime scheduledAt)
    {
        var config = masterClusterConfigurationService.Get();
        if (config?.ClusterMode == ClusterConfigurationRecordMode.Archived)
        {
            throw new InvalidOperationException("Cluster mode is archived");
        }

        return await retryVersionConflictPolicy.ExecAsync(async () =>
        {
            var jobEntity = await masterJobsService.GetAsync(jobId);
            if (jobEntity == null)
            {
                return false;
            }

            if (!jobEntity.CanReschedule())
            {
                return false;
            }

            jobEntity.Reschedule(scheduledAt);
            var abortResourceId = JobAbortSignals.ResourceId(jobEntity.Id);
            await signalService.DeleteAsync(SignalType.JobAbort, abortResourceId, RescheduledAbortSignalReason);
            await masterJobsService.UpdateAsync(jobEntity);
            return true;
        });
    }

    public bool Reschedule(Guid jobId, DateTime scheduledAt)
    {
        var config = masterClusterConfigurationService.Get();
        if (config?.ClusterMode == ClusterConfigurationRecordMode.Archived)
        {
            throw new InvalidOperationException("Cluster mode is archived");
        }

        return retryVersionConflictPolicy.Exec(() =>
        {
            var jobEntity = masterJobsService.Get(jobId);
            if (jobEntity == null)
            {
                return false;
            }

            if (!jobEntity.CanReschedule())
            {
                return false;
            }

            jobEntity.Reschedule(scheduledAt);
            var abortResourceId = JobAbortSignals.ResourceId(jobEntity.Id);
            signalService.Delete(SignalType.JobAbort, abortResourceId, RescheduledAbortSignalReason);
            masterJobsService.Update(jobEntity);
            return true;
        });
    }

    private OperationThrottler SchedulingThrottlerFor(AgentConnectionIdRecord agentConnectionId) =>
        OperationThrottlerSettingsFactory.GetSchedulingAgentThrottler(agentConnectionId.IdValue);

    private void EnforceSizeLimit(JobRecord job)
    {
        var estimated = RawMessageRecords.CalcEstimateByteSize(
            job.MsgData, 
            clusterIdLength: ClusterConnConfig.ClusterId.Length, 
            metadata: job.Metadata);
        
        var max = masterClusterConfigurationService.Get()?.MaxMessageByteSize ?? 
                  new ClusterConfigurationModel(ClusterConnConfig.ClusterId).MaxMessageByteSize;
        if (estimated > max)
        {
            throw new ArgumentException($"Message size {estimated} exceeds maximum allowed size {max}.");
        }
    }

    private void EnforceSizeLimit(RecurringScheduleRecord recur)
    {
        var estimated = RawMessageRecords
            .CalcEstimateByteSize(
                recur.MsgData, 
                clusterIdLength: ClusterConnConfig.ClusterId.Length, 
                metadata: recur.Metadata);
        
        var max = masterClusterConfigurationService.Get()?.MaxMessageByteSize ?? 
                  new ClusterConfigurationModel(ClusterConnConfig.ClusterId).MaxMessageByteSize;
        if (estimated > max)
        {
            throw new ArgumentException($"Message size {estimated} exceeds maximum allowed size {max}.");
        }
    }
    
    private BucketRecord? GetBucketAvailableForJob(JobRecord job)
    {
        return masterBucketsService.SelectBucket(job.Priority, job.WorkerLane);
    }

    private  BucketRecord? GetBucketAvailableForJob(RecurringScheduleRecord recurringSchedule)
    {
        return masterBucketsService.SelectBucket(recurringSchedule.Priority ?? JobRecordPriority.Medium);
    }
    
    private async Task< BucketRecord?> GetBucketAvailableForJobAsync(JobRecord job)
    {
        return await masterBucketsService.SelectBucketAsync(job.Priority, job.WorkerLane);
    }

    private async Task< BucketRecord?> GetBucketAvailableForJobAsync(RecurringScheduleRecord recurringSchedule)
    {
        return await masterBucketsService.SelectBucketAsync(recurringSchedule.Priority, recurringSchedule.WorkerLane);
    }
}
