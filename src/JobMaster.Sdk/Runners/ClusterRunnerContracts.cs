namespace JobMaster.Sdk.Runners;

// Cluster runner roles: one runner per worker, registered once per cluster.

// Heartbeats
public interface IKeepAliveWorkerRunner : IJobMasterRunner { }
public interface IKeepAliveHostRunner : IJobMasterRunner { }
public interface IKeepAliveAgentConnectionRunner : IJobMasterRunner { }

// Scheduling
public interface IRecentlyInsertedScheduleRecurringJobsRunner : IJobMasterRunner { }
public interface IScheduleRecurringJobsRunner : IJobMasterRunner { }
public interface IStaticRecurringDefinitionsKeepAliveRunner : IJobMasterRunner { }
public interface ICancelJobsFromRecurScheduleInactiveOrCanceledRunner : IJobMasterRunner { }

// Job and bucket coordination
public interface IAssignJobsToBucketsRunner : IJobMasterRunner { }
public interface IHeldOnMasterDeadlineTimeoutJobsRunner : IJobMasterRunner { }
public interface IWorkerStopCoordinatorRunner : IJobMasterRunner { }
public interface IDrainRunnersCoordinator : IJobMasterRunner { }
public interface IAssignedLostBucketsRunner : IJobMasterRunner { }
public interface IMarkBucketAsLostRunner : IJobMasterRunner { }
public interface IDestroyReadyToDeleteBucketsRunner : IJobMasterRunner { }

// Cleanup
public interface ICleanupDeadWorkerRunner : IJobMasterRunner { }
public interface ICleanupDeadAgentConnectionsRunner : IJobMasterRunner { }
public interface ICleanupDeadHostsRunner : IJobMasterRunner { }
public interface IDeleteExpiredGenericRecordsRunner : IJobMasterRunner { }
public interface ICleanupSignalsRunner : IJobMasterRunner { }
public interface IDeleteOldFinalJobsRunner : IJobMasterRunner { }
public interface IDeleteOldInactiveRecurringSchedulesRunner : IJobMasterRunner { }
public interface IDeleteOldLogsRunner : IJobMasterRunner { }

// Migration
public interface IMigrateJobsRunner : IJobMasterRunner { }
public interface IMigrateRecurringSchedulesRunner : IJobMasterRunner { }
