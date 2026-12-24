using System.Collections.Concurrent;
namespace JobMaster.Sdk.Keys;

public class JobMasterLockKeys : JobMasterKeyManager
{
    // The keys only hold the cluster prefix and never change, so one instance per cluster is shared.
    private static readonly ConcurrentDictionary<string, JobMasterLockKeys> ByClusterId = new();

    private JobMasterLockKeys(string clusterId) : base("Lock", clusterId)
    {
    }

    public static JobMasterLockKeys For(string clusterId) => ByClusterId.GetOrAdd(clusterId, id => new JobMasterLockKeys(id));

    public string BucketAssignerLock(int lockId) => CreateKey($"BucketAssignerLock:{lockId}");
    public string BucketAssignerImminentLock(string windowKey) => CreateKey($"BucketAssignerImminent:{windowKey}");
    
    public string BucketRunnerLock() => CreateKey($"BucketRunnerLock");
    public string BucketLock(string bucketId) => CreateKey($"BucketLock:{bucketId}");

    public string AgentConnectionLock(string agentConnectionId) => CreateKey($"AgentConnectionLock:{agentConnectionId}");
    
    public string ProcessDeadlineTimeoutLock(int lockId) => CreateKey($"ProcessDeadlineTimeout:{lockId}");
    
    public string WorkerGracefulStopLock(string workerId) => CreateKey($"WorkerFriendlyStop:{workerId}");
    public string WorkerImmediateStopLock(string workerId) => CreateKey($"WorkerImmediateStop:{workerId}");

    public string RecurringSchedulerLock(int lockId) => CreateKey($"RecurringSchedulerLock:{lockId}");

    public string RecurringScheduleProcessingLock(Guid recurringScheduleId) => CreateKey($"RecurringScheduleProcessing:{recurringScheduleId:N}");

    public string GenericRecordsCleanupLock() => CreateKey("GenericRecordsCleanup");
    
    public string JobsCleanupLock() => CreateKey("JobsCleanup");
    
    public string RecurringSchedulesCleanupLock() => CreateKey("RecurringSchedulesCleanup");

    public string RecurringSchedulePlan(Guid id) => CreateKey($"RecurringSchedulePlan:{id:N}");
    
    public string RecurringScheduleUpsertStatic(string staticId) => CreateKey($"RecurringScheduleUpsertStatic:{staticId}");

    public string StaticDefinitionsKeepAliveLock() => CreateKey("StaticDefinitionsKeepAlive");
    
    public string LockCleanupLock() => CreateKey("LockCleanup");
}