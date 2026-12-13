using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Jobs;

internal class Job : JobMasterBaseModel
{

    internal Job(string clusterId) : base(clusterId)
    {
        Id = JobMasterRandomUtil.NewGuid7();
        Status = JobStatus.PendingSave;
        CreatedAt = DateTime.UtcNow;
    }

    public static Job FromModel(JobRecord rawModel)  => JobMapper.ToJob(rawModel);
    
    public static JobRecord ToModel(Job job) => JobMapper.ToRecord(job);
    
    public JobRecord ToModel() => ToModel(this);
    
    public static Job New(
        string clusterId,
        Type jobHandlerType,
        IWritableMessageData? data = null,
        DateTime? scheduledAt = null,
        JobPriority? priority = null,
        TimeSpan? timeout = null,
        int? maxNumberOfRetries = null,
        IWritableMetadata? writableMetadata = null,
        JobTriggerSourceType triggerSourceType = JobTriggerSourceType.Once,
        ClusterConfigurationRecord? masterConfig = null,
        Guid? sourceId = null,
        string? workerLane = null)
    {
        var metadataDictionary = writableMetadata?.ToDictionary() ?? new Dictionary<string, object?>();
        var jobHandlerTypeAttributes = JobUtil.GetHandlerMetadata(jobHandlerType);

        var finalMetadataAttribute = JobMasterDictionaryUtils.Merge(jobHandlerTypeAttributes, metadataDictionary);

        var job = NewBase(clusterId, data, scheduledAt, triggerSourceType, sourceId);
        job.JobDefinitionId = JobUtil.GetJobDefinitionId(jobHandlerType);
        job.Priority = JobUtil.GetJobPriority(jobHandlerType, priority);
        job.Timeout = JobUtil.GetTimeout(jobHandlerType, timeout, masterConfig);
        job.MaxNumberOfRetries = JobUtil.GetMaxNumberOfRetries(jobHandlerType, maxNumberOfRetries, masterConfig);
        job.Metadata = new Metadata(finalMetadataAttribute);
        job.WorkerLane = JobUtil.GetWorkerLane(jobHandlerType, workerLane);

        return job;
    }
    
    public static Job FromRecurringSchedule(
        string clusterId,
        Type jobHandlerType,
        RecurringSchedule recurringSchedule, 
        DateTime scheduleAt,
        ClusterConfigurationRecord? masterConfig = null)
    {
        var job = New(
            clusterId,
            jobHandlerType,
            data: recurringSchedule.MsgData,
            scheduledAt: scheduleAt,
            triggerSourceType: recurringSchedule.RecurringScheduleType == RecurringScheduleType.Static
                ? JobTriggerSourceType.StaticRecurring
                : JobTriggerSourceType.DynamicRecurring,
            priority: recurringSchedule.Priority,
            timeout: recurringSchedule.Timeout,
            maxNumberOfRetries: recurringSchedule.MaxNumberOfRetries,
            sourceId: recurringSchedule.Id,
            masterConfig: masterConfig,
            workerLane: recurringSchedule.WorkerLane);
        
        // The schedule's metadata overrides the handler's [JobMasterMetadata], like its priority / timeout / lane.
        var recurringMetadata = recurringSchedule.Metadata?.ToDictionary() ?? new Dictionary<string, object?>();
        var finalMetadata = JobMasterDictionaryUtils.Merge(job.Metadata?.ToDictionary() ?? new Dictionary<string, object?>(), recurringMetadata);
        job.Metadata = new Metadata(finalMetadata);
        
        return job;
    }

    public static Job New<T>(
        string clusterId,
        IWritableMessageData? data = null,
        DateTime? scheduledAt = null,
        JobPriority? priority = null,
        TimeSpan? timeout = null,
        int? maxNumberOfRetries = null,
        IWritableMetadata? writableMetadata = null,
        JobTriggerSourceType triggerSourceType = JobTriggerSourceType.Once,
        ClusterConfigurationRecord? masterConfig = null,
        string? workerLane = null)
        where T : IJobMasterHandler
    {
        return New(
            clusterId,
            typeof(T), 
            data, 
            scheduledAt, 
            priority, 
            timeout, 
            maxNumberOfRetries, 
            writableMetadata, 
            triggerSourceType, 
            masterConfig,
            workerLane: workerLane);
    }

    public static Job New(
        string clusterId,
        JobDefinitionConfig config,
        IWritableMessageData? data = null,
        DateTime? scheduledAt = null,
        JobTriggerSourceType triggerSourceType = JobTriggerSourceType.Once,
        ClusterConfigurationRecord? masterConfig = null,
        Guid? sourceId = null)
    {
        var job = NewBase(clusterId, data, scheduledAt, triggerSourceType, sourceId);
        job.JobDefinitionId = config.JobDefinitionId;
        job.Priority = config.Priority ?? JobPriority.Medium;
        job.Timeout = config.Timeout ?? masterConfig?.DefaultJobTimeout ?? JobMasterDefaults.DefaultJobTimeout;
        job.MaxNumberOfRetries = JobUtil.ValidateMaxNumberOfRetries(config.MaxNumberOfRetries ?? masterConfig?.DefaultMaxOfRetryCount ?? JobMasterDefaults.MaxRetryCount);
        job.Metadata = config.Metadata ?? new Metadata();
        job.WorkerLane = config.WorkerLane;

        return job;
    }

    public Guid Id { get; internal set; }
    public DateTime CreatedAt { get; internal set; }
    public DateTime ScheduledAt { get; internal set; }
    public  DateTime? NextPlanExecutionAt { get; internal set; }
    public  JobStatus Status { get; internal set;}
    public  string? BucketId { get; internal set; }
    public  AgentConnectionIdRecord? AgentConnectionId { get; internal set; }
    public  HostIdRecord? HostId { get; internal set; }
    public  JobPriority Priority { get; internal set;}
    public  string? AgentWorkerId { get; internal set; }
    public  string JobDefinitionId { get; internal set; } = string.Empty;
    public  JobTriggerSourceType TriggerSourceType { get; internal set; }
    public  int NumberOfFailures { get; internal set; } 
    
    public Guid? PartitionLockId { get; internal set; }
    public DateTime? PartitionLockExpiresAt { get; internal set; }
    public DateTime? ProcessDeadline { get; internal set; }

    public DateTime? ProcessStartedAt { get; internal set; }

    public DateTime? FinalizedAt { get; internal set; }
    public  TimeSpan Timeout { get; internal set; }
    public  int MaxNumberOfRetries { get; internal set; }
    public IWritableMessageData MsgData { get; internal set; } = new MessageData();
    public IWritableMetadata? Metadata { get; internal set; }
    public Guid? SourceId { get; internal set; }
    
    public string? WorkerLane { get; internal set; }

    public string? Version { get; internal set; }

    private static Job NewBase(
        string clusterId,
        IWritableMessageData? data,
        DateTime? scheduledAt,
        JobTriggerSourceType triggerSourceType,
        Guid? sourceId)
    {
        return new Job(clusterId)
        {
            TriggerSourceType = triggerSourceType,
            ScheduledAt = scheduledAt ?? DateTime.UtcNow,
            NextPlanExecutionAt = scheduledAt ?? DateTime.UtcNow,
            MsgData = data ?? MessageData.Empty,
            CreatedAt = DateTime.UtcNow,
            SourceId = sourceId
        };
    }
}