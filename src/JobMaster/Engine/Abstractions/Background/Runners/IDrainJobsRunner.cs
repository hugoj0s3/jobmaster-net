namespace JobMaster.Engine.Abstractions.Background.Runners;

internal interface IDrainJobsRunner : IBucketAwareRunner
{
    void DefineBucketId(string bucketId);
}