using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.Logs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Serialization;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Ioc.Markups;

namespace JobMaster.Engine.Repositories;

internal abstract class AgentJobsDispatcherRepository : JobMasterClusterAwareComponent, IAgentJobsDispatcherRepository
{
    private readonly IAgentRawMessagesDispatcherRepository savePendingRepository;
    private readonly IAgentRawMessagesDispatcherRepository processingRepository;
    private readonly IJobMasterLogger logger;
    private readonly object initializeLock = new();
    private bool isInitialized;

    protected AgentJobsDispatcherRepository(
        JobMasterClusterConnectionConfig clusterConnConfig,
        string agentRepoTypeId,
        IAgentRawMessagesDispatcherRepository savePendingRepository,
        IAgentRawMessagesDispatcherRepository processingRepository,
        IJobMasterLogger logger) : base(clusterConnConfig)
    {
        AgentRepoTypeId = agentRepoTypeId;
        this.savePendingRepository = savePendingRepository ?? throw new ArgumentNullException(nameof(savePendingRepository));
        this.processingRepository = processingRepository ?? throw new ArgumentNullException(nameof(processingRepository));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public string AgentRepoTypeId { get; }

    public void Initialize(JobMasterAgentConnectionConfig agentConnConfig)
    {
        lock (initializeLock)
        {
            if (isInitialized)
                throw new InvalidOperationException($"{GetType().Name} is already initialized.");

            // Single connections share one raw repo for both roles, so the second check skips it.
            if (!savePendingRepository.IsInitialized)
                savePendingRepository.Initialize(agentConnConfig.Id, agentConnConfig.TransportConfig);
            if (!processingRepository.IsInitialized)
                processingRepository.Initialize(agentConnConfig.Id, agentConnConfig.ExecutionConfig);

            isInitialized = true;
        }
    }
    
    public string PushSavePendingRecur(RecurringScheduleRawModel recurringScheduleRaw)
    {
        var fullBucketAddressId = FullBucketAddressIdsUtil.GetRecurringScheduleSavePendingBucketAddress(recurringScheduleRaw.BucketId);
        var json = InternalJobMasterSerializer.Serialize(recurringScheduleRaw);
        var correlationId = GetCorrelationId(recurringScheduleRaw);

        return savePendingRepository.PushMessage(fullBucketAddressId, json, recurringScheduleRaw.CreatedAt, correlationId);
    }

    public async Task<string> PushSavePendingRecurAsync(RecurringScheduleRawModel recurringScheduleRaw)
    {
        var fullBucketAddressId = FullBucketAddressIdsUtil.GetRecurringScheduleSavePendingBucketAddress(recurringScheduleRaw.BucketId);
        var json = InternalJobMasterSerializer.Serialize(recurringScheduleRaw);
        var correlationId = GetCorrelationId(recurringScheduleRaw);

        return await savePendingRepository.PushMessageAsync(fullBucketAddressId, json, recurringScheduleRaw.CreatedAt, correlationId);
    }

    public string PushSavePendingJob(JobRawModel jobRaw)
    {
        var fullBucketAddressId = FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(jobRaw.BucketId);
        var json = InternalJobMasterSerializer.Serialize(jobRaw);
        var correlationId = GetCorrelationId(jobRaw);

        return savePendingRepository.PushMessage(fullBucketAddressId, json, jobRaw.CreatedAt, correlationId);
    }

    public async Task<string> PushSavePendingJobAsync(JobRawModel jobRaw)
    {
        var fullBucketAddressId = FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(jobRaw.BucketId);
        var json = InternalJobMasterSerializer.Serialize(jobRaw);
        var correlationId = GetCorrelationId(jobRaw);

        return await savePendingRepository.PushMessageAsync(fullBucketAddressId, json, jobRaw.CreatedAt, correlationId);
    }

    public string PushForProcessing(JobRawModel jobRaw)
    {
        var fullBucketAddressId = FullBucketAddressIdsUtil.GetJobProcessingBucketAddress(jobRaw.BucketId);
        var json = InternalJobMasterSerializer.Serialize(jobRaw);
        var correlationId = GetCorrelationId(jobRaw);

        return processingRepository.PushMessage(fullBucketAddressId, json, jobRaw.GetSafeNextPlanExecutionAt(), correlationId);
    }

    public async Task<string> PushForProcessingAsync(JobRawModel jobRaw)
    {
        var fullBucketAddressId = FullBucketAddressIdsUtil.GetJobProcessingBucketAddress(jobRaw.BucketId);
        var json = InternalJobMasterSerializer.Serialize(jobRaw);
        var correlationId = GetCorrelationId(jobRaw);

        return await processingRepository.PushMessageAsync(fullBucketAddressId, json, jobRaw.GetSafeNextPlanExecutionAt(), correlationId);
    }

    public async Task<IList<string>> BulkPushForProcessingAsync(string bucketId, IList<JobRawModel> jobRaw)
    {
        var fullBucketAddressId = FullBucketAddressIdsUtil.GetJobProcessingBucketAddress(bucketId);
        IList<(string payload, DateTime referenceTime, string correlationId)> messages = new List<(string payload, DateTime referenceTime, string correlationId)>();
        foreach (var job in jobRaw)
        {
            if (job.BucketId != bucketId)
            {
                throw new ArgumentException("All jobs must be in the same bucket");
            }

            var json = InternalJobMasterSerializer.Serialize(job);
            var correlationId = GetCorrelationId(job);

            messages.Add((json, job.GetSafeNextPlanExecutionAt(), correlationId));
        }

        return await processingRepository.BulkPushMessageAsync(fullBucketAddressId, messages);
    }

    public async Task<IList<string>> BulkPushSavePendingJobAsync(string bucketId, IList<JobRawModel> jobRaw)
    {
        var fullBucketAddressId = FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(bucketId);
        IList<(string payload, DateTime referenceTime, string correlationId)> messages = new List<(string payload, DateTime referenceTime, string correlationId)>();
        foreach (var job in jobRaw)
        {
            if (job.BucketId != bucketId)
            {
                throw new ArgumentException("All jobs must be in the same bucket");
            }

            var json = InternalJobMasterSerializer.Serialize(job);
            var correlationId = GetCorrelationId(job);

            messages.Add((json, job.CreatedAt, correlationId));
        }

        return await savePendingRepository.BulkPushMessageAsync(fullBucketAddressId, messages);
    }
    public async Task<IList<(RecurringScheduleRawModel Schedule, string AckKey)>> LeaseSavePendingRecurAsync(string bucketId, int numberOfSchedules, TimeSpan lease)
    {
        if (!IsPollingBasedForSaving)
        {
            return new List<(RecurringScheduleRawModel Schedule, string AckKey)>();
        }

        var fullBucketAddressId = FullBucketAddressIdsUtil.GetRecurringScheduleSavePendingBucketAddress(bucketId);
        var messages = await savePendingRepository.LeaseMessagesAsync(fullBucketAddressId, numberOfSchedules, lease);

        // Kept in the terminated bucket (never pulled or destroyed), so it can be looked at.
        var exhausted = messages.Where(x => x.LeaseCount >= JobMasterConstants.MaxSavePendingLeaseCount).ToList();
        if (exhausted.Count > 0)
        {
            var terminatedAddress = FullBucketAddressIdsUtil.GetTerminatedBucketAddress(fullBucketAddressId);
            foreach (var message in exhausted)
            {
                logger.Critical($"Recurring schedule message leased {message.LeaseCount} times without being saved: moved to {terminatedAddress}. {message.ToLogSummary()}", JobMasterLogCategory.Bucket, bucketId);
            }

            await savePendingRepository.CreateBucketIfNotExistsAsync(terminatedAddress);
            await savePendingRepository.UpdateBucketAsync(fullBucketAddressId, exhausted.Select(x => x.MessageId).ToList(), terminatedAddress);
        }

        var results = new List<(RecurringScheduleRawModel Schedule, string AckKey)>();
        messages = messages.Except(exhausted).ToList();
        
        foreach (var message in messages)
        {
            try
            {
                var schedule = InternalJobMasterSerializer.Deserialize<RecurringScheduleRawModel>(message.Payload);
                results.Add((schedule, message.MessageId));
            }
            catch (Exception e)
            {
                logger.Critical($"Failed to deserialize recurring schedule. {message.ToLogSummary()}", JobMasterLogCategory.Bucket, bucketId, exception: e);
            }
        }

        return results;
    }

    public async Task AckSavePendingRecurAsync(string bucketId, IList<string> ackKeys)
    {
        if (!IsPollingBasedForSaving || ackKeys.Count == 0)
        {
            return;
        }

        var fullBucketAddressId = FullBucketAddressIdsUtil.GetRecurringScheduleSavePendingBucketAddress(bucketId);
        await savePendingRepository.AckAsync(fullBucketAddressId, ackKeys);
    }

    public async Task<IList<(JobRawModel Job, string AckKey)>> LeaseSavePendingJobsAsync(string bucketId, int numberOfJobs, TimeSpan lease)
    {
        if (!IsPollingBasedForSaving)
        {
            return new List<(JobRawModel Job, string AckKey)>();
        }

        var fullBucketAddressId = FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(bucketId);
        var messages = await savePendingRepository.LeaseMessagesAsync(fullBucketAddressId, numberOfJobs, lease);

        // Kept in the terminated bucket (never pulled or destroyed), so it can be looked at.
        var exhausted = messages.Where(x => x.LeaseCount >= JobMasterConstants.MaxSavePendingLeaseCount).ToList();
        if (exhausted.Count > 0)
        {
            var terminatedAddress = FullBucketAddressIdsUtil.GetTerminatedBucketAddress(fullBucketAddressId);
            foreach (var message in exhausted)
            {
                logger.Critical($"Job message leased {message.LeaseCount} times without being saved: moved to {terminatedAddress}. {message.ToLogSummary()}", JobMasterLogCategory.Bucket, bucketId);
            }

            await savePendingRepository.CreateBucketIfNotExistsAsync(terminatedAddress);
            await savePendingRepository.UpdateBucketAsync(fullBucketAddressId, exhausted.Select(x => x.MessageId).ToList(), terminatedAddress);
        }

        var results = new List<(JobRawModel Job, string AckKey)>();
        messages = messages.Except(exhausted).ToList();

        foreach (var message in messages)
        {
            try
            {
                var job = InternalJobMasterSerializer.Deserialize<JobRawModel>(message.Payload);
                if (job != null)
                {
                    results.Add((job, message.MessageId));
                }
            }
            catch (Exception e)
            {
                logger.Critical($"Failed to deserialize job. {message.ToLogSummary()}", JobMasterLogCategory.Bucket, bucketId, exception: e);
            }
        }

        return results;
    }

    public async Task AckSavePendingJobsAsync(string bucketId, IList<string> ackKeys)
    {
        if (!IsPollingBasedForSaving || ackKeys.Count == 0)
        {
            return;
        }

        var fullBucketAddressId = FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(bucketId);
        await savePendingRepository.AckAsync(fullBucketAddressId, ackKeys);
    }

    public bool IsPollingBasedForSaving => savePendingRepository.IsPollingBased;
    
    public async Task<IList<JobRawModel>> PullForProcessingAsync(string bucketId, int numberOfJobs, DateTime? scheduleTo)
    {
        if (!IsPollingBasedForProcessing)
        {
            return new List<JobRawModel>();
        }

        var fullBucketAddressId = FullBucketAddressIdsUtil.GetJobProcessingBucketAddress(bucketId);
        var messages = await processingRepository.PullMessagesAsync(fullBucketAddressId, numberOfJobs, scheduleTo);

        var results = new List<JobRawModel>();
        foreach (var message in messages)
        {
            try
            {
                var job = InternalJobMasterSerializer.Deserialize<JobRawModel>(message.Payload);
                results.Add(job);
            }
            catch (Exception e)
            {
                // Any exception: the batch is already pulled (deleted on SQL/RavenDB), so one bad message must not lose the rest.
                logger.Critical($"Failed to deserialize job. {message.ToLogSummary()}", JobMasterLogCategory.Bucket, bucketId, exception: e);
            }
        }

        return results;
    }

    public bool IsPollingBasedForProcessing => processingRepository.IsPollingBased;
    
    public async Task<bool> HasJobsAsync(string bucketId)
    {
        var savePendingAddress = FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(bucketId);
        var processingAddress = FullBucketAddressIdsUtil.GetJobProcessingBucketAddress(bucketId);
        var recurringScheduleAddress = FullBucketAddressIdsUtil.GetRecurringScheduleSavePendingBucketAddress(bucketId);

        return await savePendingRepository.HasJobsAsync(savePendingAddress) ||
               await savePendingRepository.HasJobsAsync(recurringScheduleAddress) ||
               await processingRepository.HasJobsAsync(processingAddress);
    }

    public async Task CreateBucketAsync(string bucketId)
    {
        var savePendingAddress = FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(bucketId);
        var processingAddress = FullBucketAddressIdsUtil.GetJobProcessingBucketAddress(bucketId);
        var recurringScheduleAddress = FullBucketAddressIdsUtil.GetRecurringScheduleSavePendingBucketAddress(bucketId);

        await savePendingRepository.CreateBucketAsync(savePendingAddress);
        await savePendingRepository.CreateBucketAsync(recurringScheduleAddress);
        await processingRepository.CreateBucketAsync(processingAddress); 
    }
    
    public async Task DestroyBucketAsync(string bucketId)
    {
        var savePendingAddress = FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(bucketId);
        var processingAddress = FullBucketAddressIdsUtil.GetJobProcessingBucketAddress(bucketId);
        var recurringScheduleAddress = FullBucketAddressIdsUtil.GetRecurringScheduleSavePendingBucketAddress(bucketId);

        await savePendingRepository.DestroyBucketAsync(savePendingAddress);
        await savePendingRepository.DestroyBucketAsync(recurringScheduleAddress);
        await processingRepository.DestroyBucketAsync(processingAddress);
    }

    private static string GetCorrelationId(JobRawModel job)
    {
        // CorrelationId: JobId in 'N' format (32 digits, no hyphens)
        return job.Id.ToString("N");
    }

    private static string GetCorrelationId(RecurringScheduleRawModel recur)
    {
        // CorrelationId: RecurringSchedule Id in 'N' format (32 digits, no hyphens)
        return recur.Id.ToString("N");
    }
}
