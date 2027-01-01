using JobMaster.Sdk;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Models;
using JobMaster.Extensibility;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Scheduling;

/// <summary>
/// Singleton implementation of <see cref="IJobMasterScheduler"/>.
/// Prefer injecting <see cref="IJobMasterScheduler"/> from the DI container over using <see cref="Instance"/> directly.
/// </summary>
internal class JobMasterScheduler : IJobMasterScheduler, IJobMasterSchedulerAdvanced
{
    private static IJobMasterRuntime JobMasterRuntime => JobMasterRuntimeSingleton.Instance;

    private JobMasterScheduler()
    {
    }

    /// <summary>The global singleton instance of the scheduler.</summary>
    public static IJobMasterScheduler Instance { get; } = new JobMasterScheduler();

    public IJobMasterSchedulerAdvanced Advanced => this;

    public JobScheduleReceipt OnceNow<T>(
        IWritableMessageData? msgData = null, 
        string? clusterId = null,
        JobPriority? priority = null,
        string? workerLane = null,
        TimeSpan? timeout = null, 
        int? maxNumberOfRetries = null, 
        IWritableMetadata? metadata = null) where T : IJobMasterHandler
    {
       
        var job = NewJob<T>(clusterId, msgData, priority, timeout, maxNumberOfRetries, metadata, DateTime.UtcNow, workerLane);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);
        
        var bucket = SaveJob(jobRawModel);
        return ToReceipt(jobRawModel, bucket);
    }
    
    public async Task<JobScheduleReceipt> OnceNowAsync<T>(
        IWritableMessageData? msgData = null, 
        string? clusterId = null,
        JobPriority? priority = null, 
        string? workerLane = null,
        TimeSpan? timeout = null, 
        int? maxNumberOfRetries = null, 
        IWritableMetadata? metadata = null) where T : IJobMasterHandler
    {
        var job = NewJob<T>(clusterId, msgData, priority, timeout, maxNumberOfRetries, metadata, DateTime.UtcNow, workerLane);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);
        
        var bucket = await SaveJobAsync(jobRawModel);
        
        return ToReceipt(jobRawModel, bucket);
    }

    public JobScheduleReceipt OnceAt<T>(
        DateTime scheduledAt, 
        IWritableMessageData? msgData = null, 
        string? clusterId = null,
        JobPriority? priority = null, 
        string? workerLane = null,
        TimeSpan? timeout = null, 
        int? maxNumberOfRetries = null, 
        IWritableMetadata? metadata = null) where T : IJobMasterHandler
    {
        var job = NewJob<T>(clusterId, msgData, priority, timeout, maxNumberOfRetries, metadata, scheduledAt, workerLane);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);
        var bucket = SaveJob(jobRawModel);
        
        return ToReceipt(jobRawModel, bucket);
    }

    public JobScheduleReceipt OnceAfter<T>(
        TimeSpan after, 
        IWritableMessageData? msgData = null, 
        string? clusterId = null,
        JobPriority? priority = null, 
        string? workerLane = null,
        TimeSpan? timeout = null, 
        int? maxNumberOfRetries = null, 
        IWritableMetadata? metadata = null) where T : IJobMasterHandler
    {
        var scheduledAt = DateTime.UtcNow.Add(after);
        var job = NewJob<T>(clusterId, msgData, priority, timeout, maxNumberOfRetries, metadata, scheduledAt, workerLane);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);
        var bucket = SaveJob(jobRawModel);
        
        return ToReceipt(jobRawModel, bucket);
    }

    public async Task<JobScheduleReceipt> OnceAtAsync<T>(
        DateTime scheduledAt, 
        IWritableMessageData? msgData = null, 
        string? clusterId = null,
        JobPriority? priority = null, 
        string? workerLane = null,
        TimeSpan? timeout = null, 
        int? maxNumberOfRetries = null, 
        IWritableMetadata? metadata = null) where T : IJobMasterHandler
    {
        var job = NewJob<T>(clusterId, msgData, priority, timeout, maxNumberOfRetries, metadata, scheduledAt, workerLane);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);
        
        var bucket = await SaveJobAsync(jobRawModel);
        return ToReceipt(jobRawModel, bucket);
    }

    public async Task<JobScheduleReceipt> OnceAfterAsync<T>(TimeSpan after, IWritableMessageData? msgData = null, string? clusterId = null, JobPriority? priority = null, string? workerLane = null, TimeSpan? timeout = null, int? maxNumberOfRetries = null, IWritableMetadata? metadata = null) where T : IJobMasterHandler
    {
        var scheduledAt = DateTime.UtcNow.Add(after);
        var job = NewJob<T>(clusterId, msgData, priority, timeout, maxNumberOfRetries, metadata, scheduledAt, workerLane);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);
        
        var bucket = await SaveJobAsync(jobRawModel);
        return ToReceipt(jobRawModel, bucket);
    }

    public RecurringScheduleReceipt Recurring<T>(IRecurrenceCompiledExpr expression, IWritableMessageData? data = null, string? clusterId = null, JobPriority? priority = null, string? workerLane = null, TimeSpan? timeout = null, int? maxNumberOfRetries = null,
        IWritableMetadata? metadata = null, DateTime? startAfter = null, DateTime? endBefore = null) where T : IJobMasterHandler
    {
        var recurring = NewRecurSchedule<T>(clusterId, data, expression, priority, timeout, maxNumberOfRetries, metadata, startAfter, endBefore, workerLane);
        var raw = recurring.ToModel();
        EnsureCanSave(raw);
        var bucket = SaveRecurringSchedule(raw);
        return ToReceipt(raw, bucket);
    }

    public async Task<RecurringScheduleReceipt> RecurringAsync<T>(IRecurrenceCompiledExpr expression, IWritableMessageData? data = null, string? clusterId = null, JobPriority? priority = null,  string? workerLane = null, TimeSpan? timeout = null, int? maxNumberOfRetries = null,
        IWritableMetadata? metadata = null, DateTime? startAfter = null, DateTime? endBefore = null) where T : IJobMasterHandler
    {
        var recurring = NewRecurSchedule<T>(clusterId, data, expression, priority, timeout, maxNumberOfRetries, metadata, startAfter, endBefore, workerLane);
        var raw = recurring.ToModel();
        EnsureCanSave(raw);
        var bucket = await SaveRecurringScheduleAsync(raw);
        
        return ToReceipt(raw, bucket);
    }

    public RecurringScheduleReceipt Recurring<T>(string expressionTypeId, string expression, IWritableMessageData? data = null, string? clusterId = null, JobPriority? priority = null, string? workerLane = null, TimeSpan? timeout = null, int? maxNumberOfRetries = null,
        IWritableMetadata? metadata = null, DateTime? startAfter = null, DateTime? endBefore = null) where T : IJobMasterHandler
    {
        var compiled = RecurrenceExprCompilers.Compile(expressionTypeId, expression);
        var recurring = NewRecurSchedule<T>(clusterId, data, compiled, priority, timeout, maxNumberOfRetries, metadata, startAfter, endBefore, workerLane);
        var raw = recurring.ToModel();
        EnsureCanSave(raw);
        var bucket = SaveRecurringSchedule(raw);
        return ToReceipt(raw, bucket);
    }

    public async Task<RecurringScheduleReceipt> RecurringAsync<T>(string expressionTypeId, string expression, IWritableMessageData? data = null, string? clusterId = null, JobPriority? priority = null, string? workerLane = null,  TimeSpan? timeout = null, int? maxNumberOfRetries = null,
        IWritableMetadata? metadata = null, DateTime? startAfter = null, DateTime? endBefore = null) where T : IJobMasterHandler
    {
        var compiled = RecurrenceExprCompilers.Compile(expressionTypeId, expression);
        var recurring = NewRecurSchedule<T>(clusterId, data, compiled, priority, timeout, maxNumberOfRetries, metadata, startAfter, endBefore, workerLane);
        var raw = recurring.ToModel();
        EnsureCanSave(raw);
        var bucket = await SaveRecurringScheduleAsync(raw);
        return ToReceipt(raw, bucket);
    }

    public Task<bool> CancelJobAsync(Guid jobId, string? clusterId = null)
    {
        var schedulerClusterAware = EnsureGetSchedulerClusterAware(clusterId);
        return schedulerClusterAware.CancelJobAsync(jobId);
    }

    public bool CancelJob(Guid jobId, string? clusterId = null)
    {
        var schedulerClusterAware = EnsureGetSchedulerClusterAware(clusterId);
        return schedulerClusterAware.CancelJob(jobId);
    }

    public async Task<JobAbortResult> TryAbortJobAsync(Guid jobId, string? clusterId = null)
    {
        var schedulerClusterAware = EnsureGetSchedulerClusterAware(clusterId);
        var result = await schedulerClusterAware.TryAbortJobAsync(jobId);
        return result.ToPublic();
    }

    public JobAbortResult TryAbortJob(Guid jobId, string? clusterId = null)
    {
        var schedulerClusterAware = EnsureGetSchedulerClusterAware(clusterId);
        var result = schedulerClusterAware.TryAbortJob(jobId);
        return result.ToPublic();
    }

    public Task<bool> CancelRecurringAsync(Guid recurringScheduleId, string? clusterId = null)
    {
        var schedulerClusterAware = EnsureGetSchedulerClusterAware(clusterId);
        return schedulerClusterAware.CancelRecurringAsync(recurringScheduleId);
    }

    public bool CancelRecurring(Guid recurringScheduleId, string? clusterId = null)
    {
        var schedulerClusterAware = EnsureGetSchedulerClusterAware(clusterId);
        return schedulerClusterAware.CancelRecurring(recurringScheduleId);
    }

    public Task<bool> RescheduleAsync(Guid jobId, DateTime scheduledAt, string? clusterId = null)
    {
        var schedulerClusterAware = EnsureGetSchedulerClusterAware(clusterId);
        return schedulerClusterAware.RescheduleAsync(jobId, scheduledAt);
    }

    public bool Reschedule(Guid jobId, DateTime scheduledAt, string? clusterId = null)
    {
        var schedulerClusterAware = EnsureGetSchedulerClusterAware(clusterId);
        return schedulerClusterAware.Reschedule(jobId, scheduledAt);
    }
    
    // The generic Advanced.OnceNow<TDefinition>/OnceAt<TDefinition>/OnceAfter<TDefinition> (+ Async) methods
    // are implemented explicitly below: a single class cannot implicitly implement both this interface's
    // OnceNow<T>() (constrained to IJobMasterHandler) and IJobMasterSchedulerAdvanced's OnceNow<TDefinition>()
    // (constrained to JobDefinitionConfigAttribute) under the same public member name — C# requires matching
    // constraints for implicit implementations (CS0425/CS0111). Explicit implementation sidesteps this since
    // they're only reachable through IJobMasterSchedulerAdvanced (i.e. via the Advanced property), which is
    // the only intended access path anyway.

    JobScheduleReceipt IJobMasterSchedulerAdvanced.OnceNow<TDefinition>(
        IWritableMessageData? msgData,
        string? clusterId,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata)
        => OnceNow(ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), priority, workerLane, timeout, maxNumberOfRetries, metadata), msgData, clusterId);

    public JobScheduleReceipt OnceNow(
        JobDefinitionConfig config,
        IWritableMessageData? msgData = null,
        string? clusterId = null)
    {
        var job = NewJob(clusterId, config, msgData, DateTime.UtcNow);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);

        var bucket = SaveJob(jobRawModel);

        return ToReceipt(jobRawModel, bucket);
    }

    async Task<JobScheduleReceipt> IJobMasterSchedulerAdvanced.OnceNowAsync<TDefinition>(
        IWritableMessageData? msgData,
        string? clusterId,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata)
        => await OnceNowAsync(ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), priority, workerLane, timeout, maxNumberOfRetries, metadata), msgData, clusterId);

    public async Task<JobScheduleReceipt> OnceNowAsync(
        JobDefinitionConfig config,
        IWritableMessageData? msgData = null,
        string? clusterId = null)
    {
        var job = NewJob(clusterId, config, msgData, DateTime.UtcNow);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);

        var bucket = await SaveJobAsync(jobRawModel);

        return ToReceipt(jobRawModel, bucket);
    }

    JobScheduleReceipt IJobMasterSchedulerAdvanced.OnceAt<TDefinition>(
        DateTime scheduledAt,
        IWritableMessageData? msgData,
        string? clusterId,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata)
        => OnceAt(ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), priority, workerLane, timeout, maxNumberOfRetries, metadata), scheduledAt, msgData, clusterId);

    public JobScheduleReceipt OnceAt(
        JobDefinitionConfig config,
        DateTime scheduledAt,
        IWritableMessageData? msgData = null,
        string? clusterId = null)
    {
        var job = NewJob(clusterId, config, msgData, scheduledAt);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);
        var bucket = SaveJob(jobRawModel);

        return ToReceipt(jobRawModel, bucket);
    }

    async Task<JobScheduleReceipt> IJobMasterSchedulerAdvanced.OnceAtAsync<TDefinition>(
        DateTime scheduledAt,
        IWritableMessageData? msgData,
        string? clusterId,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata)
        => await OnceAtAsync(ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), priority, workerLane, timeout, maxNumberOfRetries, metadata), scheduledAt, msgData, clusterId);

    public async Task<JobScheduleReceipt> OnceAtAsync(
        JobDefinitionConfig config,
        DateTime scheduledAt,
        IWritableMessageData? msgData = null,
        string? clusterId = null)
    {
        var job = NewJob(clusterId, config, msgData, scheduledAt);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);

        var bucket = await SaveJobAsync(jobRawModel);
        return ToReceipt(jobRawModel, bucket);
    }

    JobScheduleReceipt IJobMasterSchedulerAdvanced.OnceAfter<TDefinition>(
        TimeSpan after,
        IWritableMessageData? msgData,
        string? clusterId,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata)
        => OnceAfter(ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), priority, workerLane, timeout, maxNumberOfRetries, metadata), after, msgData, clusterId);

    public JobScheduleReceipt OnceAfter(
        JobDefinitionConfig config,
        TimeSpan after,
        IWritableMessageData? msgData = null,
        string? clusterId = null)
    {
        var scheduledAt = DateTime.UtcNow.Add(after);
        var job = NewJob(clusterId, config, msgData, scheduledAt);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);
        var bucket = SaveJob(jobRawModel);

        return ToReceipt(jobRawModel, bucket);
    }

    async Task<JobScheduleReceipt> IJobMasterSchedulerAdvanced.OnceAfterAsync<TDefinition>(
        TimeSpan after,
        IWritableMessageData? msgData,
        string? clusterId,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata)
        => await OnceAfterAsync(ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), priority, workerLane, timeout, maxNumberOfRetries, metadata), after, msgData, clusterId);

    public async Task<JobScheduleReceipt> OnceAfterAsync(
        JobDefinitionConfig config,
        TimeSpan after,
        IWritableMessageData? msgData = null,
        string? clusterId = null)
    {
        var scheduledAt = DateTime.UtcNow.Add(after);
        var job = NewJob(clusterId, config, msgData, scheduledAt);
        var jobRawModel = job.ToModel();
        EnsureCanSave(jobRawModel);

        var bucket = await SaveJobAsync(jobRawModel);
        return ToReceipt(jobRawModel, bucket);
    }

    RecurringScheduleReceipt IJobMasterSchedulerAdvanced.Recurring<TDefinition>(
        IRecurrenceCompiledExpr expression,
        IWritableMessageData? data,
        string? clusterId,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata,
        DateTime? startAfter,
        DateTime? endBefore)
        => Recurring(ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), priority, workerLane, timeout, maxNumberOfRetries, metadata), expression, data, clusterId, startAfter, endBefore);

    public RecurringScheduleReceipt Recurring(
        JobDefinitionConfig config,
        IRecurrenceCompiledExpr expression,
        IWritableMessageData? data = null,
        string? clusterId = null,
        DateTime? startAfter = null,
        DateTime? endBefore = null)
    {
        var recurring = NewRecurSchedule(clusterId, config, data, expression, startAfter, endBefore);
        var raw = recurring.ToModel();
        EnsureCanSave(raw);
        var bucket = SaveRecurringSchedule(raw);
        return ToReceipt(raw, bucket);
    }

    async Task<RecurringScheduleReceipt> IJobMasterSchedulerAdvanced.RecurringAsync<TDefinition>(
        IRecurrenceCompiledExpr expression,
        IWritableMessageData? data,
        string? clusterId,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata,
        DateTime? startAfter,
        DateTime? endBefore)
        => await RecurringAsync(ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), priority, workerLane, timeout, maxNumberOfRetries, metadata), expression, data, clusterId, startAfter, endBefore);

    public async Task<RecurringScheduleReceipt> RecurringAsync(
        JobDefinitionConfig config,
        IRecurrenceCompiledExpr expression,
        IWritableMessageData? data = null,
        string? clusterId = null,
        DateTime? startAfter = null,
        DateTime? endBefore = null)
    {
        var recurring = NewRecurSchedule(clusterId, config, data, expression, startAfter, endBefore);
        var raw = recurring.ToModel();
        EnsureCanSave(raw);
        var bucket = await SaveRecurringScheduleAsync(raw);
        return ToReceipt(raw, bucket);
    }

    RecurringScheduleReceipt IJobMasterSchedulerAdvanced.Recurring<TDefinition>(
        string expressionTypeId,
        string expression,
        IWritableMessageData? data,
        string? clusterId,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata,
        DateTime? startAfter,
        DateTime? endBefore)
        => Recurring(ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), priority, workerLane, timeout, maxNumberOfRetries, metadata), expressionTypeId, expression, data, clusterId, startAfter, endBefore);

    public RecurringScheduleReceipt Recurring(
        JobDefinitionConfig config,
        string expressionTypeId,
        string expression,
        IWritableMessageData? data = null,
        string? clusterId = null,
        DateTime? startAfter = null,
        DateTime? endBefore = null)
    {
        var compiled = RecurrenceExprCompilers.Compile(expressionTypeId, expression);
        var recurring = NewRecurSchedule(clusterId, config, data, compiled, startAfter, endBefore);
        var raw = recurring.ToModel();
        EnsureCanSave(raw);
        var bucket = SaveRecurringSchedule(raw);
        return ToReceipt(raw, bucket);
    }

    async Task<RecurringScheduleReceipt> IJobMasterSchedulerAdvanced.RecurringAsync<TDefinition>(
        string expressionTypeId,
        string expression,
        IWritableMessageData? data,
        string? clusterId,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata,
        DateTime? startAfter,
        DateTime? endBefore)
        => await RecurringAsync(ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), priority, workerLane, timeout, maxNumberOfRetries, metadata), expressionTypeId, expression, data, clusterId, startAfter, endBefore);

    public async Task<RecurringScheduleReceipt> RecurringAsync(
        JobDefinitionConfig config,
        string expressionTypeId,
        string expression,
        IWritableMessageData? data = null,
        string? clusterId = null,
        DateTime? startAfter = null,
        DateTime? endBefore = null)
    {
        var compiled = RecurrenceExprCompilers.Compile(expressionTypeId, expression);
        var recurring = NewRecurSchedule(clusterId, config, data, compiled, startAfter, endBefore);
        var raw = recurring.ToModel();
        EnsureCanSave(raw);
        var bucket = await SaveRecurringScheduleAsync(raw);
        return ToReceipt(raw, bucket);
    }

    /// <summary>
    /// Returns <paramref name="config"/> unchanged when no override is set, otherwise a new
    /// <see cref="JobDefinitionConfig"/> with the same <see cref="JobDefinitionConfig.JobDefinitionId"/>
    /// and each override applied on top of <paramref name="config"/>'s own values. Used only by the
    /// <c>TDefinition</c>-generic Advanced overloads, since <paramref name="config"/> there
    /// comes from <c>TDefinition</c>'s fixed, static <see cref="JobDefinitionConfig"/>
    /// rather than being built fresh per call.
    /// </summary>
    private static JobDefinitionConfig ApplyOverrides(
        JobDefinitionConfig config,
        JobPriority? priority,
        string? workerLane,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? metadata)
    {
        if (priority is null && workerLane is null && timeout is null && maxNumberOfRetries is null && metadata is null)
        {
            return config;
        }

        return new JobDefinitionConfig(
            config.JobDefinitionId,
            priority: priority ?? config.Priority,
            timeout: timeout ?? config.Timeout,
            maxNumberOfRetries: maxNumberOfRetries ?? config.MaxNumberOfRetries,
            workerLane: workerLane ?? config.WorkerLane,
            metadata: metadata ?? config.Metadata,
            clusterId: config.ClusterId);
    }

    private static string ResolveClusterId(string? clusterId)
    {
        if (clusterId != null)
        {
            // Matched ignoring case, but the job/schedule must carry the configured casing.
            return JobMasterClusterConnectionConfig.ToConfiguredClusterId(clusterId);
        }

        if (JobMasterClusterConnectionConfig.Default == null)
        {
            throw new KeyNotFoundException("Default cluster config not found");
        }

        return JobMasterClusterConnectionConfig.Default.ClusterId;
    }

    private Job NewJob(
        string? clusterId,
        JobDefinitionConfig config,
        IWritableMessageData? data,
        DateTime? scheduledAt)
    {
        clusterId = ResolveClusterId(clusterId ?? config.ClusterId);
        var clusterConfiguration = EnsureGetMasterClusterConfigurationService(clusterId).Get();
        return Job.New(
            clusterId,
            config,
            data,
            scheduledAt,
            triggerSourceType: JobTriggerSourceType.Once,
            masterConfig: clusterConfiguration);
    }

    private RecurringSchedule NewRecurSchedule(
        string? clusterId,
        JobDefinitionConfig config,
        IWritableMessageData? values,
        IRecurrenceCompiledExpr expression,
        DateTime? startAfter,
        DateTime? endBefore)
    {
        RecurrenceExprCompilers.EnsureRegistered(expression.ExpressionTypeId);
        clusterId = ResolveClusterId(clusterId ?? config.ClusterId);
        return RecurringSchedule.New(
            clusterId,
            config,
            values,
            expression,
            RecurringScheduleType.Dynamic,
            staticDefinitionId: null,
            startAfter,
            endBefore);
    }

    private RecurringSchedule NewRecurSchedule<T>(
        string? clusterId,
        IWritableMessageData? values, 
        IRecurrenceCompiledExpr expression, 
        JobPriority? priority,
        TimeSpan? timeout, 
        int? maxNumberOfRetries, 
        IWritableMetadata? metadata,
        DateTime? startAfter,
        DateTime? endBefore,
        string? workerLane) where T : IJobMasterHandler
    {
        RecurrenceExprCompilers.EnsureRegistered(expression.ExpressionTypeId);
        clusterId = ResolveClusterId(JobUtil.GetClusterId(typeof(T), clusterId));
        var rec = RecurringSchedule.New<T>(
            clusterId,
            values,
            expression,
            priority,
            timeout,
            maxNumberOfRetries,
            metadata,
            RecurringScheduleType.Dynamic,
            staticDefinitionId: null,
            startAfter,
            endBefore,
            workerLane);
        return rec;
    }
    
    private Job NewJob<T>(
        string? clusterId,
        IWritableMessageData? data,
        JobPriority? priority,
        TimeSpan? timeout,
        int? maxNumberOfRetries,
        IWritableMetadata? writableMetadata,
        DateTime? scheduledAt,
        string? workerLane) where T : IJobMasterHandler
    {
        clusterId = ResolveClusterId(JobUtil.GetClusterId(typeof(T), clusterId));
        var clusterConfiguration = EnsureGetMasterClusterConfigurationService(clusterId).Get();
        return Job.New<T>(
            clusterId,
            data,
            scheduledAt,
            priority: priority,
            timeout: timeout,
            maxNumberOfRetries: maxNumberOfRetries,
            writableMetadata: writableMetadata,
            triggerSourceType: JobTriggerSourceType.Once,
            masterConfig: clusterConfiguration,
            workerLane: workerLane);
    }
    
    

    // Validates against the model's already-resolved ClusterId (explicit → definition/attribute → default),
    // never the raw clusterId argument, which would silently fall back to the default cluster.
    private void EnsureCanSave(RecurringScheduleRecord recurringSchMd)
    {
        if (recurringSchMd.MaxNumberOfRetries < 0)
        {
            throw new ArgumentException("MaxNumberOfRetries cannot be negative.");
        }

        EnsureCanSave(recurringSchMd.ClusterId);
        var config = EnsureGetMasterClusterConfigurationService(recurringSchMd.ClusterId).Get();
        if (config == null)
            throw new KeyNotFoundException("Cluster config not found");

        // Checked, not stored: a schedule without its own priority still resolves the handler's on each run.
        var priority = recurringSchMd.Priority?.ToPublic() ?? JobUtil.GetHandlerPriority(recurringSchMd.JobDefinitionId);
        if (priority.HasValue &&
            JobMasterClusterConnectionConfig.TryGet(recurringSchMd.ClusterId, includeNotReady: true)
                ?.IsPriorityDisabled(priority.Value) == true)
        {
            throw new InvalidOperationException(
                $"Priority {priority.Value} is disabled on cluster '{recurringSchMd.ClusterId}'. " +
                $"Cannot schedule recurring schedule '{recurringSchMd.JobDefinitionId}'.");
        }
    }

    private void EnsureCanSave(JobRecord job)
    {
        JobScheduleChecks.EnsureValidValues(job);

        EnsureCanSave(job.ClusterId);
        var config = EnsureGetMasterClusterConfigurationService(job.ClusterId).Get();
        if (config == null)
            throw new KeyNotFoundException("Cluster config not found");

        JobScheduleChecks.EnsurePriorityEnabled(job);
    }

    private void EnsureCanSave(string? cluserId)
    {
        if (JobMasterRuntime == null || !JobMasterRuntime.Started)
            throw new InvalidOperationException("JobMasterRuntime is not initialized");

        cluserId = ResolveClusterId(cluserId);
        var config = EnsureGetMasterClusterConfigurationService(cluserId).Get();
        if (config == null)
            throw new KeyNotFoundException("Cluster config not found");
        
        EnsureGetSchedulerClusterAware(cluserId);
    }
    
    private IJobMasterSchedulerClusterAware EnsureGetSchedulerClusterAware(string? clusterId)
    {
        if (JobMasterRuntime == null || !JobMasterRuntime.Started)
            throw new InvalidOperationException("JobMasterRuntime is not initialized");

        clusterId = ResolveClusterId(clusterId);
        var factory = JobMasterClusterAwareComponentFactories.GetFactory(clusterId);

        return factory.GetComponent<IJobMasterSchedulerClusterAware>();
    }

    private IMasterClusterConfigurationService EnsureGetMasterClusterConfigurationService(string? clusterId)
    {
        clusterId = ResolveClusterId(clusterId);
        var factory = JobMasterClusterAwareComponentFactories.GetFactory(clusterId);
        return factory.GetComponent<IMasterClusterConfigurationService>();
    }
    
    
    private BucketRecord? SaveJob(JobRecord jobRawModel)
    {
        var service = EnsureGetSchedulerClusterAware(jobRawModel.ClusterId);
        return service.Schedule(jobRawModel);
    }

    private BucketRecord? SaveRecurringSchedule(RecurringScheduleRecord recurringRawModel)
    {
        var service = EnsureGetSchedulerClusterAware(recurringRawModel.ClusterId);
        return service.Schedule(recurringRawModel);
    }

    private Task<BucketRecord?> SaveJobAsync(JobRecord jobRawModel)
    {
        var service = EnsureGetSchedulerClusterAware(jobRawModel.ClusterId);
        return service.ScheduleAsync(jobRawModel);
    }

    private Task<BucketRecord?> SaveRecurringScheduleAsync(RecurringScheduleRecord recurringRawModel)
    {
        var service = EnsureGetSchedulerClusterAware(recurringRawModel.ClusterId);
        return service.ScheduleAsync(recurringRawModel);
    }

    public async Task ConfirmOnMasterAsync(IEnumerable<JobScheduleReceipt> receipts)
    {
        var accepted = receipts.Where(r => r.Status == ScheduleReceiptStatus.AcceptedOnTransport);
        foreach (var cluster in accepted.GroupBy(r => r.ClusterId, StringComparer.OrdinalIgnoreCase))
        {
            var service = EnsureGetSchedulerClusterAware(cluster.Key);
            await service.ConfirmJobsOnMasterAsync(cluster.Select(r => r.model).ToList());
        }
    }

    public async Task ConfirmOnMasterAsync(IEnumerable<RecurringScheduleReceipt> receipts)
    {
        var accepted = receipts.Where(r => r.Status == ScheduleReceiptStatus.AcceptedOnTransport);
        foreach (var cluster in accepted.GroupBy(r => r.ClusterId, StringComparer.OrdinalIgnoreCase))
        {
            var service = EnsureGetSchedulerClusterAware(cluster.Key);
            await service.ConfirmRecurringSchedulesOnMasterAsync(cluster.Select(r => r.model).ToList());
        }
    }

    // Only accepted on the transport: try to save it on master already cancelled first; if it's already there
    // (e.g. the agent saved it), cancel it by id like CancelJobAsync.
    public async Task<bool> CancelJobAsync(JobScheduleReceipt receipt)
    {
        var service = EnsureGetSchedulerClusterAware(receipt.ClusterId);
        if (receipt.Status == ScheduleReceiptStatus.AcceptedOnTransport &&
            await service.InsertCancelledJobAsync(receipt.model))
        {
            return true;
        }

        return await service.CancelJobAsync(receipt.JobId);
    }

    public async Task<bool> CancelRecurringAsync(RecurringScheduleReceipt receipt)
    {
        var service = EnsureGetSchedulerClusterAware(receipt.ClusterId);
        if (receipt.Status == ScheduleReceiptStatus.AcceptedOnTransport &&
            await service.InsertCancelledRecurringScheduleAsync(receipt.model))
        {
            return true;
        }

        return await service.CancelRecurringAsync(receipt.RecurringScheduleId);
    }

    // bucket: where the cluster-aware scheduler handed it on the agent transport; null = stored on master.
    private static JobScheduleReceipt ToReceipt(JobRecord model, BucketRecord? bucket) =>
        new(StatusOf(bucket), model);

    private static RecurringScheduleReceipt ToReceipt(RecurringScheduleRecord model, BucketRecord? bucket) =>
        new(StatusOf(bucket), model);

    private static ScheduleReceiptStatus StatusOf(BucketRecord? bucket) =>
        bucket is null ? ScheduleReceiptStatus.StoredOnMaster : ScheduleReceiptStatus.AcceptedOnTransport;
}
