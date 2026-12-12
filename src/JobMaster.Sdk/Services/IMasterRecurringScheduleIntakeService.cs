using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

/// <summary>
/// Runs on the receiving side of a cross-cluster recurring-schedule transfer: either an <c>Archived</c> cluster
/// (finalized schedules being purged elsewhere) or an <c>Active</c> cluster (schedules being migrated off a
/// <c>Migrating</c> cluster). The sending cluster resolves this service for the target cluster and never
/// touches the target's <see cref="Repositories.IMasterRecurringSchedulesRepository"/> directly.
/// </summary>
public interface IMasterRecurringScheduleIntakeService : IJobMasterClusterAwareService
{
    /// <summary>
    /// Inserts each recurring schedule that doesn't already exist in this cluster, reassigning it here
    /// first. The required incoming status depends on this cluster's own mode: a final status on an
    /// Archived cluster, <c>Active</c> on an Active cluster (receiving a migrated schedule) — throws
    /// otherwise. Existing rows are left untouched.
    /// Returns the ids confirmed in this cluster (inserted now or already there). Callers must only delete
    /// these from the source: a schedule missing from the result may not have been saved.
    /// </summary>
    Task<IList<Guid>> BulkInsertIfNotExistsAsync(IList<RecurringScheduleRecord> schedules);
}
