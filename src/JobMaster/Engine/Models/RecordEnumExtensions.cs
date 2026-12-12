using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Models;

/// <summary>
/// Converts between JobMaster's public enums and JobMaster.Sdk's copies (same values, so a cast),
/// and gives the SDK copies the same status helpers as the public ones.
/// </summary>
internal static class RecordEnumExtensions
{
    public static JobRecordStatus ToRecord(this JobStatus status) => (JobRecordStatus)status;
    public static JobStatus ToPublic(this JobRecordStatus status) => (JobStatus)status;

    public static JobRecordPriority ToRecord(this JobPriority priority) => (JobRecordPriority)priority;
    public static JobPriority ToPublic(this JobRecordPriority priority) => (JobPriority)priority;

    public static JobRecordTriggerSourceType ToRecord(this JobTriggerSourceType type) => (JobRecordTriggerSourceType)type;
    public static JobTriggerSourceType ToPublic(this JobRecordTriggerSourceType type) => (JobTriggerSourceType)type;

    public static IList<JobRecordStatus> ToRecord(this IEnumerable<JobStatus> statuses) => statuses.Select(ToRecord).ToList();

    public static bool IsFinalStatus(this JobRecordStatus status) => status.ToPublic().IsFinalStatus();
    public static bool IsBucketStatus(this JobRecordStatus status) => status.ToPublic().IsBucketStatus();
    public static bool IsPreExecutionBucketStatus(this JobRecordStatus status) => status.ToPublic().IsPreExecutionBucketStatus();
    public static bool IsRecurringTrigger(this JobRecordTriggerSourceType type) => type.ToPublic().IsRecurringTrigger();

    public static RecurringScheduleRecordStatus ToRecord(this RecurringScheduleStatus status) => (RecurringScheduleRecordStatus)status;
    public static RecurringScheduleStatus ToPublic(this RecurringScheduleRecordStatus status) => (RecurringScheduleStatus)status;

    public static RecurringScheduleRecordType ToRecord(this RecurringScheduleType type) => (RecurringScheduleRecordType)type;
    public static RecurringScheduleType ToPublic(this RecurringScheduleRecordType type) => (RecurringScheduleType)type;

    public static bool IsFinalStatus(this RecurringScheduleRecordStatus status) => status.ToPublic().IsFinalStatus();
    public static bool IsCanceledOrInactive(this RecurringScheduleRecordStatus status) => status.ToPublic().IsCanceledOrInactive();

    public static AgentWorkerRecordMode ToRecord(this AgentWorkerMode mode) => (AgentWorkerRecordMode)mode;
    public static AgentWorkerMode ToPublic(this AgentWorkerRecordMode mode) => (AgentWorkerMode)mode;
    public static bool IsFullOr(this AgentWorkerRecordMode mode, AgentWorkerMode other) => mode.ToPublic().IsFullOr(other);

    public static ClusterConfigurationRecordMode ToRecord(this ClusterMode mode) => (ClusterConfigurationRecordMode)mode;
    public static ClusterMode ToPublic(this ClusterConfigurationRecordMode mode) => (ClusterMode)mode;

    public static BucketRecordStatus ToRecord(this BucketStatus status) => (BucketRecordStatus)status;
    public static BucketStatus ToPublic(this BucketRecordStatus status) => (BucketStatus)status;

    public static BucketRecordType ToRecord(this BucketType type) => (BucketRecordType)type;
    public static BucketType ToPublic(this BucketRecordType type) => (BucketType)type;
}
