using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Models;

/// <summary>The public job status rules; the lists are the SDK's (<see cref="SdkRecordEnumExtensions"/>).</summary>
internal static class JobStatusUtil
{
    public static bool IsFinalStatus(this JobStatus jobStatus) => jobStatus.ToRecord().IsFinalStatus();

    /// <summary>Job is assigned to a bucket (has BucketId set), including actively running ones.</summary>
    public static bool IsBucketStatus(this JobStatus jobStatus) => jobStatus.ToRecord().IsBucketStatus();

    /// <summary>Job is in a bucket but not yet executing — eligible for transitions (onboard, enqueue, flush).</summary>
    public static bool IsPreExecutionBucketStatus(this JobStatus jobStatus) => jobStatus.ToRecord().IsPreExecutionBucketStatus();
}
