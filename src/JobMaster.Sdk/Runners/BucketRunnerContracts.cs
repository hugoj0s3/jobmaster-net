namespace JobMaster.Sdk.Runners;

// Bucket runner roles. Transport roles are resolved by the transport side's repo type, execution roles by the
// execution side's; a role with neither marker is registered once per cluster.

public interface ISavePendingJobsRunner : ITransportBucketRunner { }
public interface ISaveRecurringSchedulerRunner : ITransportBucketRunner { }
public interface IDrainSavePendingJobsRunner : ITransportBucketRunner { }
public interface IDrainSavePendingRecurringScheduleRunner : ITransportBucketRunner { }

public interface IJobsExecutionRunner : IExecutionBucketRunner { }
public interface IDrainProcessingJobsRunner : IExecutionBucketRunner { }

public interface IMarkBucketReadyToDeleteRunner : IBucketRunner { }
