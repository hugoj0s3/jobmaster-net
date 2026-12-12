using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

/// <summary>
/// The cluster operations a worker's runners use: job and bucket transitions done the engine's way (locks, fresh
/// reads, retries), so a runner doesn't have to repeat them.
/// </summary>
public interface IWorkerClusterOperations : IJobMasterClusterAwareService
{
    /// <summary>
    /// Sends jobs already assigned to <paramref name="bucket"/> to it. When the bucket's job engine runs in this
    /// process, a job due soon goes straight into it instead of through the agent connection.
    /// </summary>
    Task BulkDispatchJobsToBucketAsync(BucketRecord bucket, IList<JobRecord> jobs);
    void MarkAsHeldOnMaster(Guid jobId);
    void CancelJob(Guid jobId);
    void Upsert(JobRecord jobRawModel);
    Task UpsertAsync(JobRecord jobRawModel);
    
    void Update(JobRecord jobRawModel, JobExecutionRecord? jobExecution = null, OperationThrottler? throttler = null);
    Task UpdateAsync(JobRecord jobRawModel, JobExecutionRecord? jobExecution = null, OperationThrottler? throttler = null);
    
    Task AddJobExecutionAsync(JobExecutionRecord jobExecution);
    
    void Upsert(RecurringScheduleRecord recurringScheduleRawModel);
    Task MarkBucketAsLostAsync(BucketRecord bucket);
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