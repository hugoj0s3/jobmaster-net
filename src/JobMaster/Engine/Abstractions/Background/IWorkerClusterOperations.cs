using JobMaster.Sdk.Services;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Background;

internal interface IWorkerClusterOperations : IJobMasterClusterAwareService
{
    Task BulkDispatchJobsToBucketAsync(IJobMasterBackgroundAgentWorker backgroundAgentWorker, BucketModel bucket, IList<JobRecord> jobs);
    void MarkAsHeldOnMaster(Guid jobId);
    void CancelJob(Guid jobId);
    void Upsert(JobRecord jobRawModel);
    Task UpsertAsync(JobRecord jobRawModel);
    
    void Update(JobRecord jobRawModel, JobExecutionRecord? jobExecution = null, OperationThrottler? throttler = null);
    Task UpdateAsync(JobRecord jobRawModel, JobExecutionRecord? jobExecution = null, OperationThrottler? throttler = null);
    
    Task AddJobExecutionAsync(JobExecutionRecord jobExecution);
    
    void Upsert(RecurringScheduleRecord recurringScheduleRawModel);
    Task MarkBucketAsLostAsync(BucketModel bucket);
    Task MarkBucketAsLostAsync(string bucketId);
    Task MarkBucketAsLostIfNotDrainingAsync(string bucketId);
    Task MarkBucketAsReadyToDeleteAsync(string bucketId);
    Task MarkBucketAsReadyToDrainAsync(string bucketId);
    Task<int> CountActiveCoordinatorWorkersAsync();
    Task<int> CountWorkersAsync();
    
    Task ExecWithRetryAsync(Action<IWorkerClusterOperations> func, int maxRetries = 5, int millisecondsToDelay = 200);
    Task ExecWithRetryAsync(Func<IWorkerClusterOperations, Task> func, int maxRetries = 5, int millisecondsToDelay = 200);
    Task<T> ExecWithRetryAsync<T>(Func<IWorkerClusterOperations, Task<T>> func, int maxRetries = 5, int millisecondsToDelay = 200);

    Task BulkUpdateAsync(BulkJobUpdateRequest request);
    Task<IList<JobRecord>> BulkUpdateAsync(IList<JobRecord> jobs);

    Task AddAsync(JobRecord job);
}