namespace JobMaster.Engine.Abstractions.Background.Runners;

/// <summary>
/// Interface for job execution runners that handle processing jobs within specific buckets.
/// </summary>
internal interface IJobsExecutionRunner : IBucketAwareRunner
{
    void DefineBucketId(string bucketId, JobPriority priority);
    JobPriority Priority { get; }
}