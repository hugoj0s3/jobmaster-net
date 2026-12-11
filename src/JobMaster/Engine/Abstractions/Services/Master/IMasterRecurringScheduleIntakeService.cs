using JobMaster.Engine.Abstractions.Ioc.Markups;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Sdk.Models;

namespace JobMaster.Engine.Abstractions.Services.Master;

/// <summary>
/// Runs on the receiving side of a cross-cluster recurring-schedule transfer — either an
/// <see cref="JobMaster.ClusterMode.Archived"/> cluster (finalized schedules being purged
/// elsewhere) or an <see cref="JobMaster.ClusterMode.Active"/> cluster (schedules being
/// migrated off a <see cref="JobMaster.ClusterMode.Migrating"/> cluster). Resolved
/// cross-cluster via <see cref="Ioc.IJobMasterClusterAwareComponentFactory.GetComponent{TComponent}"/> —
/// the caller never touches this cluster's
/// <see cref="JobMaster.Engine.Abstractions.Repositories.Master.IMasterRecurringSchedulesRepository"/> directly.
/// </summary>
internal interface IMasterRecurringScheduleIntakeService : IJobMasterClusterAwareService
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
