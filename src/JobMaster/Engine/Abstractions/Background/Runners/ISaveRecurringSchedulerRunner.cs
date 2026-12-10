namespace JobMaster.Engine.Abstractions.Background.Runners;

internal interface ISaveRecurringSchedulerRunner : IBucketAwareRunner
{
    void DefineBucketId(string bucketId);
}