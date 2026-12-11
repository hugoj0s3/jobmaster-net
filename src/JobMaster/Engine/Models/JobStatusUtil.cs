namespace JobMaster.Engine.Models;

internal static class JobStatusUtil
{
    public static bool IsFinalStatus(this JobStatus jobStatus) => GetFinalStatuses().Contains(jobStatus);

    /// <summary>Job is assigned to a bucket (has BucketId set), including actively running ones.</summary>
    public static bool IsBucketStatus(this JobStatus jobStatus) => GetBucketStatuses().Contains(jobStatus);

    /// <summary>Job is in a bucket but not yet executing — eligible for transitions (onboard, enqueue, flush).</summary>
    public static bool IsPreExecutionBucketStatus(this JobStatus jobStatus) => GetPreExecutionBucketStatuses().Contains(jobStatus);

    public static IList<JobStatus> GetFinalStatuses() =>
        new List<JobStatus>
        {
            JobStatus.Succeeded,
            JobStatus.Failed,
            JobStatus.Cancelled,
            JobStatus.Aborted
        };

    public static IList<JobStatus> GetBucketStatuses() =>
        new List<JobStatus>
        {
            JobStatus.InBucket,
            JobStatus.Onboarded,
            JobStatus.Queued,
            JobStatus.Processing,
        };

    public static IList<JobStatus> GetPreExecutionBucketStatuses() =>
        new List<JobStatus>
        {
            JobStatus.InBucket,
            JobStatus.Onboarded,
            JobStatus.Queued,
        };
}