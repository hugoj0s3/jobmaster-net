namespace JobMaster.Engine.Abstractions.Background.Runners;

internal interface ISavePendingJobsRunner : IBucketAwareRunner
{
    void DefineBucketId(string bucketId);
}