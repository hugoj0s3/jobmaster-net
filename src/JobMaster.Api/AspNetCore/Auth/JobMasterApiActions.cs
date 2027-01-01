namespace JobMaster.Api;

/// <summary>
/// Groups of API endpoints that change things, set for every cluster with <see cref="JobMasterApiOptions.SetActions"/>
/// and for one cluster with <see cref="JobMasterApiOptions.SetClusterActions"/>. No group is set by default (ReadOnly):
/// the API only reads. A group no cluster has gets no routes at all; on a cluster without it, its routes answer 404.
/// </summary>
[Flags]
public enum JobMasterApiActions
{
    /// <summary>Read only.</summary>
    ReadOnly = 0,

    /// <summary>Schedule, cancel, abort and reschedule jobs.</summary>
    Jobs = 1,

    /// <summary>Create and cancel recurring schedules.</summary>
    RecurringSchedules = 2,

    /// <summary>Stop workers, gracefully or immediately.</summary>
    Workers = 4,
}
