namespace JobMaster.Engine.Models;

internal static class JobMasterJobStatusUtil
{
    public static bool IsFinalStatus(this JobMasterJobStatus jobStatus) => GetFinalStatuses().Contains(jobStatus);

    /// <summary>Job is assigned to a bucket (has BucketId set), including actively running ones.</summary>
    public static bool IsBucketStatus(this JobMasterJobStatus jobStatus) => GetBucketStatuses().Contains(jobStatus);

    /// <summary>Job is in a bucket but not yet executing — eligible for transitions (onboard, enqueue, flush).</summary>
    public static bool IsPreExecutionBucketStatus(this JobMasterJobStatus jobStatus) => GetPreExecutionBucketStatuses().Contains(jobStatus);

    public static IList<JobMasterJobStatus> GetFinalStatuses() =>
        new List<JobMasterJobStatus>
        {
            JobMasterJobStatus.Succeeded,
            JobMasterJobStatus.Failed,
            JobMasterJobStatus.Cancelled,
            JobMasterJobStatus.Aborted
        };

    public static IList<JobMasterJobStatus> GetBucketStatuses() =>
        new List<JobMasterJobStatus>
        {
            JobMasterJobStatus.InBucket,
            JobMasterJobStatus.Onboarded,
            JobMasterJobStatus.Queued,
            JobMasterJobStatus.Processing,
        };

    public static IList<JobMasterJobStatus> GetPreExecutionBucketStatuses() =>
        new List<JobMasterJobStatus>
        {
            JobMasterJobStatus.InBucket,
            JobMasterJobStatus.Onboarded,
            JobMasterJobStatus.Queued,
        };
}